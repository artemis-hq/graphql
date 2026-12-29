//! Tests for `ServerBuilder::wire_schema`, `ServerBuilder::try_wire_schema`,
//! `SchemaWiringContext`, and `ServerBuilder::transformed_subgraph`.

use std::borrow::Cow;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use artemis_core::{
    CacheControlOptions, FieldError, FieldResolver, ResolveContext, ResolveFuture,
    SyncFieldResolver, TypeResolver,
};
use artemis_dataloader::BatchLoader;
use artemis_federation::{EntityContext, EntityResolver, Representation};
use artemis_server::{
    DiagnosticCode, DirectiveSite, Error, FederationMode, FilteredRequirements, Request,
    Requirements, Server, TransformedSubgraph, Value, stream,
};

use crate::common::rt;

// ---------------------------------------------------------------------------
// Shared test helpers
// ---------------------------------------------------------------------------

struct AliasSyncResolver {
    source_key: String,
    prefix: String,
}

impl SyncFieldResolver for AliasSyncResolver {
    fn resolve_sync(&self, ctx: ResolveContext<'_>) -> Result<Value, FieldError> {
        let raw = ctx
            .parent
            .as_object()
            .and_then(|o| o.get(&self.source_key))
            .and_then(Value::as_str)
            .unwrap_or("missing");
        Ok(Value::String(format!("{}{raw}", self.prefix)))
    }
}

struct KindCowTypeResolver;

impl TypeResolver for KindCowTypeResolver {
    fn resolve_type(
        &self,
        _value: &Value,
        _abstract_type: &str,
        _data: &artemis_server::RequestData,
    ) -> Option<String> {
        panic!("expected zero-alloc resolve_type_cow fast path");
    }

    fn resolve_type_cow<'v>(
        &self,
        value: &'v Value,
        _abstract_type: &str,
        _data: &artemis_server::RequestData,
    ) -> Option<Cow<'v, str>> {
        value
            .as_object()
            .and_then(|o| o.get("kind"))
            .and_then(Value::as_str)
            .map(Cow::Borrowed)
    }
}

struct UpperWrapper(Arc<dyn FieldResolver>);

impl FieldResolver for UpperWrapper {
    fn resolve<'a>(&'a self, ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        let inner = self.0.resolve(ctx);
        ResolveFuture::pending(async move {
            let mut rv = inner.await?;
            if let Value::String(s) = &mut rv.value {
                *s = s.to_uppercase();
            }
            Ok(rv)
        })
    }
}

#[derive(Clone)]
struct UserLoader;

impl BatchLoader for UserLoader {
    type Key = String;
    type Value = Value;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[String],
    ) -> impl Future<Output = Result<HashMap<String, Value>, Self::Error>> + Send {
        let map = keys
            .iter()
            .map(|id| {
                (
                    id.clone(),
                    Value::object([
                        ("id", Value::from(id.as_str())),
                        ("rawName", Value::from(format!("user-{id}"))),
                    ]),
                )
            })
            .collect();
        std::future::ready(Ok(map))
    }
}

struct DefaultPrefixEntityResolver(&'static str);

impl EntityResolver for DefaultPrefixEntityResolver {
    fn resolve_entities<'a>(
        &'a self,
        ctx: EntityContext<'a>,
        representations: Vec<Representation>,
    ) -> artemis_core::BoxFuture<'a, artemis_federation::EntityBatchResult> {
        let prefix = self.0;
        let ty = ctx.type_name.to_owned();
        let out = representations
            .into_iter()
            .map(|rep| {
                let id = rep
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_owned();
                Ok(artemis_core::ResolvedValue::new(Value::object([
                    ("id", Value::from(id.as_str())),
                    ("label", Value::from(format!("{prefix}:{ty}:{id}"))),
                ])))
            })
            .collect();
        Box::pin(std::future::ready(Ok(out)))
    }
}

// ---------------------------------------------------------------------------
// 1. Single-pass `wire_schema`: schema inspection, tags, custom directives,
//    `sync_resolver`, `sync_resolver_impl`, `default_type_resolver_impl`,
//    and `app_data` / `app_data_arc`.
// ---------------------------------------------------------------------------

#[test]
fn wire_schema_single_pass_inspects_merged_schema_tags_directives_and_app_data() {
    #[derive(Debug)]
    struct WiringConfig {
        prefix: String,
    }

    let config = Arc::new(WiringConfig {
        prefix: "store:".to_owned(),
    });
    let sdl_base = r#"
        directive @tag(name: String!) repeatable on FIELD_DEFINITION | OBJECT
        directive @alias(from: String!) on FIELD_DEFINITION

        type Query {
            node: Node
            greeting(name: String!): String! @tag(name: "storefront")
        }

        interface Node {
            id: ID!
        }

        type Product implements Node {
            id: ID!
        }
    "#;
    // Extension merged into Product across a second SDL document.
    let sdl_ext = r#"
        extend type Product {
            displayTitle: String! @tag(name: "storefront") @alias(from: "raw_title")
        }
    "#;

    let server = Server::builder()
        .sdl(sdl_base)
        .sdl(sdl_ext)
        .app_data_arc(Arc::clone(&config))
        .query("node", |_| {
            Ok(Value::object([
                ("kind", Value::from("Product")),
                ("id", Value::from("p1")),
                ("raw_title", Value::from("Widget")),
            ]))
        })
        .wire_schema(|w| {
            assert!(!w.is_federated());
            assert!(w.federation_metadata().is_none());

            let cfg = w.app_data::<WiringConfig>().expect("app_data present");
            let cfg_arc = w
                .app_data_arc::<WiringConfig>()
                .expect("app_data_arc present");
            assert_eq!(cfg.prefix, "store:");
            assert_eq!(cfg_arc.prefix, "store:");

            // Iterate merged object types directly while mutably registering on `w`
            // (verifies `'a` lifetime separation on `w.schema()`).
            for obj in w.schema().object_types() {
                for field in obj.fields.values() {
                    if w.has_resolver(&obj.name, &field.name) {
                        continue;
                    }
                    if let Some(alias_dir) = field.directive("alias")
                        && field.has_tag("storefront")
                    {
                        let source_key =
                            alias_dir.arg_str("from").expect("@alias(from:)").to_owned();
                        w.sync_resolver_impl(
                            &obj.name,
                            &field.name,
                            AliasSyncResolver {
                                source_key,
                                prefix: cfg.prefix.clone(),
                            },
                        );
                    } else if obj.name == "Query" && field.has_tag("storefront") {
                        w.sync_resolver(&obj.name, &field.name, |ctx| {
                            let name: String = ctx.arg("name")?;
                            Ok(format!("Welcome, {name}!"))
                        });
                    }
                }
            }

            w.default_type_resolver_impl(KindCowTypeResolver);
        })
        .build()
        .expect("single-pass wired server should build");

    let resp = rt().block_on(server.execute(Request::new(
        r#"{ greeting(name: "Ada") node { __typename id ... on Product { displayTitle } } }"#,
    )));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"greeting":"Welcome, Ada!","node":{"__typename":"Product","id":"p1","displayTitle":"store:Widget"}}"#
    );
}

#[test]
fn wire_schema_default_type_resolver_closure() {
    let sdl = r"
        type Query { item: SearchResult }
        union SearchResult = Book | Author
        type Book { title: String! }
        type Author { name: String! }
    ";
    let server = Server::builder()
        .sdl(sdl)
        .wire_schema(|w| {
            w.query("item", |_| {
                Ok(Value::object([
                    ("kind", Value::from("Book")),
                    ("title", Value::from("Dune")),
                ]))
            });
            w.default_type_resolver(|value, _, _| {
                value
                    .as_object()
                    .and_then(|o| o.get("kind"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            });
        })
        .build()
        .expect("valid server");

    let resp = rt().block_on(server.execute(Request::new(
        "{ item { __typename ... on Book { title } } }",
    )));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"item":{"__typename":"Book","title":"Dune"}}"#
    );
}

// ---------------------------------------------------------------------------
// 2. Requirements::default() & FilteredRequirements integration
// ---------------------------------------------------------------------------

#[test]
fn wire_schema_satisfies_requirements_and_filtered_requirements() {
    let sdl = r#"
        directive @tag(name: String!) repeatable on FIELD_DEFINITION

        type Query {
            owned: String!
            withArg(x: Int!): Int!
            ignored: String! @tag(name: "unowned")
            prop: String!
        }
        type Subscription {
            ticks: Int!
        }
    "#;

    // Missing resolvers fail even when a `wire_schema` callback is installed.
    let err = Server::builder()
        .sdl(sdl)
        .requirements(Requirements::default().ignore_tag("unowned"))
        .wire_schema(|w| {
            // Only wire `owned`; leave `withArg`, `prop`, and `ticks` missing.
            w.query("owned", |_| Ok("ok"));
        })
        .build()
        .unwrap_err();
    let missing_fields: Vec<_> = err
        .diagnostics_with_code(DiagnosticCode::MissingResolver)
        .filter_map(|d| d.coordinate.as_deref())
        .collect();
    assert!(missing_fields.contains(&"Query.withArg"), "{err}");
    assert!(missing_fields.contains(&"Query.prop"), "{err}");
    assert!(!missing_fields.contains(&"Query.owned"), "{err}");
    assert!(!missing_fields.contains(&"Query.ignored"), "{err}");
    assert!(err.has(DiagnosticCode::MissingSubscribeResolver), "{err}");

    // Wiring all unignored required fields (using resolver + default_resolver + subscription)
    // satisfies `FilteredRequirements`.
    let server = Server::builder()
        .sdl(sdl)
        .requirements(FilteredRequirements::default().ignore_tag("unowned"))
        .subscription_event("ticks", |ctx| {
            let n = ctx.parent_value().as_i64().unwrap_or(0);
            Ok(n * 10)
        })
        .wire_schema(|w| {
            w.query("owned", |_| Ok("ok"));
            w.sync_resolver("Query", "withArg", |ctx| {
                let x: i64 = ctx.arg("x")?;
                Ok(x + 1)
            });
            w.default_resolver("Query", "prop");
            w.subscription("ticks", |_| Ok(stream::iter([1_i64, 2])));
        })
        .build()
        .expect("all required fields wired or ignored");

    let resp = rt().block_on(
        server.execute(
            Request::new("{ owned withArg(x: 41) prop }")
                .root_value(Value::object([("prop", Value::from("from-root"))])),
        ),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"owned":"ok","withArg":42,"prop":"from-root"}"#
    );

    rt().block_on(async {
        let mut events = server
            .subscribe(Request::new("subscription { ticks }"))
            .await
            .expect("subscribed");
        assert_eq!(
            events.next().await.unwrap().to_json_string(),
            r#"{"data":{"ticks":10}}"#
        );
        assert_eq!(
            events.next().await.unwrap().to_json_string(),
            r#"{"data":{"ticks":20}}"#
        );
        assert!(events.next().await.is_none());
    });
}

#[test]
fn static_subscription_event_without_wired_subscribe_still_fails_even_if_ignored_by_filter() {
    let sdl = r#"
        directive @tag(name: String!) repeatable on FIELD_DEFINITION
        type Query { ok: Boolean! }
        type Subscription { ticks: Int! @tag(name: "unowned") }
    "#;
    let err = Server::builder()
        .sdl(sdl)
        .requirements(Requirements::default().ignore_tag("unowned"))
        .query("ok", |_| Ok(true))
        .subscription_event("ticks", |ctx| Ok(ctx.parent_value().clone()))
        .wire_schema(|_w| {})
        .build()
        .unwrap_err();
    assert!(err.has(DiagnosticCode::MissingSubscribeResolver), "{err}");
}

// ---------------------------------------------------------------------------
// 3. Directive wiring interaction
// ---------------------------------------------------------------------------

#[test]
fn directive_wiring_wraps_resolvers_registered_in_wire_schema() {
    struct HelloSync;
    impl SyncFieldResolver for HelloSync {
        fn resolve_sync(&self, _ctx: ResolveContext<'_>) -> Result<Value, FieldError> {
            Ok(Value::from("hello sync"))
        }
    }

    let sdl = r"
        directive @upper on FIELD_DEFINITION
        type Query {
            loudSync: String! @upper
            loudClosure: String! @upper
            loudDefault: String! @upper
        }
    ";

    let server = Server::builder()
        .sdl(sdl)
        .directive("upper", |_site: &DirectiveSite<'_>, inner| {
            Ok(Arc::new(UpperWrapper(inner)) as Arc<dyn FieldResolver>)
        })
        .wire_schema(|w| {
            w.sync_resolver_impl("Query", "loudSync", HelloSync);
            w.resolver("Query", "loudClosure", |_| async { Ok("hello async") });
            w.default_resolver("Query", "loudDefault");
        })
        .build()
        .expect("directive should wrap wired resolvers");

    let resp = rt().block_on(
        server.execute(
            Request::new("{ loudSync loudClosure loudDefault }")
                .root_value(Value::object([("loudDefault", Value::from("hello prop"))])),
        ),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"loudSync":"HELLO SYNC","loudClosure":"HELLO ASYNC","loudDefault":"HELLO PROP"}"#
    );
}

// ---------------------------------------------------------------------------
// 4. Invalid coordinates, duplicates, and hostile sequences
// ---------------------------------------------------------------------------

#[test]
fn wire_schema_invalid_coordinates_surface_structured_diagnostics() {
    let sdl = r"
        type Query { ok: String! scalarField: Int! }
        interface Node { id: ID! }
        type Item implements Node { id: ID! }
    ";

    let err = Server::builder()
        .sdl(sdl)
        .query("ok", |_| Ok("ok"))
        .query("scalarField", |_| Ok(1))
        .wire_schema(|w| {
            // Unknown type
            w.sync_resolver("Ghost", "field", |_| Ok("x"));
            // Non-object type (interface)
            w.sync_resolver("Node", "id", |_| Ok("x"));
            // Introspection type rejected as unknown
            w.sync_resolver("__Schema", "types", |_| Ok("x"));
            // Unknown field on existing object
            w.sync_resolver("Item", "missingField", |_| Ok("x"));
            // Not an abstract type
            w.type_resolver("Item", |_, _, _| None);
            // Unknown abstract type
            w.type_resolver("NoSuchInterface", |_, _, _| None);
            // Entity on plain schema
            w.entity("Item", |_, rep| Ok(rep.into_value()));
            // Subscription event on non-subscription schema
            w.subscription_event("ticks", |_| Ok(1));
        })
        .build()
        .unwrap_err();

    assert!(err.has(DiagnosticCode::UnknownType), "{err}");
    assert!(err.has(DiagnosticCode::NotAnObjectType), "{err}");
    assert!(err.has(DiagnosticCode::UnknownField), "{err}");
    assert!(err.has(DiagnosticCode::NotAnAbstractType), "{err}");
    assert!(err.has(DiagnosticCode::FederationDisabled), "{err}");

    let coords: Vec<_> = err
        .diagnostics
        .iter()
        .filter_map(|d| d.coordinate.as_deref())
        .collect();
    assert!(coords.contains(&"Ghost.field"), "{err}");
    assert!(coords.contains(&"Node.id"), "{err}");
    assert!(coords.contains(&"__Schema.types"), "{err}");
    assert!(coords.contains(&"Item.missingField"), "{err}");
    assert!(coords.contains(&"Item"), "{err}");
    assert!(coords.contains(&"NoSuchInterface"), "{err}");
}

#[test]
fn wire_schema_detects_duplicates_across_static_and_wired_registrations() {
    let sdl = r"
        type Query {
            a: String!
            b: String!
            c: String!
            node: Node
        }
        interface Node { id: ID! }
        type Item implements Node { id: ID! }
    ";

    let err = Server::builder()
        .sdl(sdl)
        .query("a", |_| Ok("static"))
        .property_field("Query", "b")
        .query("node", |_| Ok(Value::Null))
        .type_resolver("Node", |_, _, _| Some("Item".to_owned()))
        .default_type_resolver(|_, _, _| None)
        .wire_schema(|w| {
            // Duplicates static resolver
            w.sync_resolver("Query", "a", |_| Ok("wired"));
            // Duplicates static property_field
            w.sync_resolver("Query", "b", |_| Ok("wired"));
            // Wired resolver + wired default_resolver on same field
            w.sync_resolver("Query", "c", |_| Ok("wired"));
            w.default_resolver("Query", "c");
            // Duplicates static type_resolver & default_type_resolver
            w.type_resolver("Node", |_, _, _| Some("Item".to_owned()));
            w.default_type_resolver(|_, _, _| None);
        })
        .build()
        .unwrap_err();

    let dup_resolvers: Vec<_> = err
        .diagnostics_with_code(DiagnosticCode::DuplicateResolver)
        .filter_map(|d| d.coordinate.as_deref())
        .collect();
    assert!(dup_resolvers.contains(&"Query.a"), "{err}");
    assert!(dup_resolvers.contains(&"Query.b"), "{err}");
    assert!(dup_resolvers.contains(&"Query.c"), "{err}");
    assert_eq!(
        err.diagnostics_with_code(DiagnosticCode::DuplicateTypeResolver)
            .count(),
        2,
        "{err}"
    );
}

#[test]
fn wire_schema_not_called_when_sdl_or_schema_fails() {
    let called = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&called);

    // Syntax error
    let err = Server::builder()
        .sdl("type Query { broken(")
        .wire_schema(move |_| {
            flag.store(true, Ordering::SeqCst);
        })
        .build()
        .unwrap_err();
    assert!(err.has(DiagnosticCode::SdlSyntax), "{err}");
    assert!(!called.load(Ordering::SeqCst));

    // Semantic schema validation error (unknown return type)
    let flag2 = Arc::clone(&called);
    let err2 = Server::builder()
        .sdl("type Query { bad: DoesNotExist }")
        .wire_schema(move |_| {
            flag2.store(true, Ordering::SeqCst);
        })
        .build()
        .unwrap_err();
    assert!(err2.has(DiagnosticCode::InvalidSchema), "{err2}");
    assert!(!called.load(Ordering::SeqCst));
}

// ---------------------------------------------------------------------------
// 5. Multiple `.wire_schema(...)` & `.try_wire_schema(...)` composition
// ---------------------------------------------------------------------------

#[test]
fn multiple_wire_schema_callbacks_compose_in_registration_order() {
    let sdl = r"
        type Query {
            first: String!
            second: String!
            fallback: String!
        }
    ";

    let server = Server::builder()
        .sdl(sdl)
        .wire_schema(|w| {
            assert!(!w.has_resolver("Query", "first"));
            w.query("first", |_| Ok("from-1"));
            assert!(w.has_resolver("Query", "first"));
        })
        .try_wire_schema(|w| -> Result<(), Error> {
            assert!(w.has_resolver("Query", "first"));
            assert!(!w.has_resolver("Query", "second"));
            w.query("second", |_| Ok("from-2"));
            Ok(())
        })
        .wire_schema(|w| {
            // Fill any remaining query fields not yet wired by earlier callbacks.
            for field in w.schema().query_type().fields.values() {
                if !w.has_resolver("Query", &field.name) {
                    let name = field.name.clone();
                    w.sync_resolver("Query", name.clone(), move |_| Ok(format!("auto:{name}")));
                }
            }
        })
        .build()
        .expect("composed callbacks should build");

    let resp = rt().block_on(server.execute(Request::new("{ first second fallback }")));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"first":"from-1","second":"from-2","fallback":"auto:fallback"}"#
    );
}

#[test]
fn try_wire_schema_and_report_error_collect_all_diagnostics() {
    let sdl = "type Query { a: String! b: String! }";

    let err = Server::builder()
        .sdl(sdl)
        .wire_schema(|w| {
            w.query("a", |_| Ok("ok"));
            w.report_error_at("Query.a", "bad directive argument on Query.a");
        })
        .try_wire_schema(|w| -> Result<(), &'static str> {
            w.query("b", |_| Ok("ok"));
            Err("second wiring pass failed")
        })
        .build()
        .unwrap_err();

    let wiring_errs: Vec<_> = err
        .diagnostics_with_code(DiagnosticCode::SchemaWiringFailed)
        .collect();
    assert_eq!(wiring_errs.len(), 2, "{err}");
    assert_eq!(wiring_errs[0].coordinate.as_deref(), Some("Query.a"));
    assert!(wiring_errs[0].message.contains("bad directive argument"));
    assert_eq!(wiring_errs[1].coordinate, None);
    assert!(wiring_errs[1].message.contains("second wiring pass failed"));
}

// ---------------------------------------------------------------------------
// 6. Federation subgraph: metadata, entities, `_service { sdl }`, `_entities`
// ---------------------------------------------------------------------------

#[test]
fn wire_schema_federation_metadata_entities_and_service_sdl() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key", "@tag"])

        directive @upper on FIELD_DEFINITION

        type Query {
            ping: String!
        }

        type User @key(fields: "id") {
            id: ID!
            displayName: String! @tag(name: "storefront") @upper
        }

        type Product @key(fields: "id") {
            id: ID!
            label: String!
        }
    "#;

    let server = Server::builder()
        .sdl(sdl)
        .loader(UserLoader)
        .directive("upper", |_site: &DirectiveSite<'_>, inner| {
            Ok(Arc::new(UpperWrapper(inner)) as Arc<dyn FieldResolver>)
        })
        .query("ping", |_| Ok("pong"))
        .wire_schema(|w| {
            assert!(w.is_federated());
            let meta = w
                .federation_metadata()
                .expect("federated schema exposes SubgraphMetadata");
            assert!(meta.entity("User").is_some());
            assert!(meta.entity("Product").is_some());

            // Federation-provided root fields are reported as already resolved so
            // generic loops over `Query` fields skip them safely.
            assert!(w.has_resolver("Query", "_service"));
            assert!(w.has_resolver("Query", "_entities"));

            // Wire User entity via dataloader and Product via default entity resolver.
            w.entity_loader::<UserLoader>("User", "id");
            w.default_entity_resolver(DefaultPrefixEntityResolver("wired"));
            assert!(w.has_entity_resolver("User"));
            assert!(w.has_default_entity_resolver());

            // Wire tagged field on User.
            for obj in w.schema().object_types() {
                for field in obj.fields.values() {
                    if field.has_tag("storefront") {
                        w.sync_resolver_impl(
                            &obj.name,
                            &field.name,
                            AliasSyncResolver {
                                source_key: "rawName".to_owned(),
                                prefix: "u:".to_owned(),
                            },
                        );
                    }
                }
            }
        })
        .build()
        .expect("federated wired server should build");

    assert!(server.is_federated());
    assert!(server.service_sdl().unwrap().contains("type User"));

    // `_service { sdl }` works.
    let service_resp = rt().block_on(server.execute(Request::new("{ _service { sdl } }")));
    assert!(service_resp.errors.is_empty(), "{:?}", service_resp.errors);
    let sdl_out = service_resp
        .data
        .unwrap()
        .as_object()
        .and_then(|o| o.get("_service"))
        .and_then(Value::as_object)
        .and_then(|o| o.get("sdl"))
        .and_then(Value::as_str)
        .unwrap()
        .to_owned();
    assert!(sdl_out.contains("type Product @key"), "{sdl_out}");

    // `_entities` executes both dataloader-wired `User` (with `@upper`-wrapped wired
    // `displayName`) and default-entity-wired `Product`.
    let entities_resp = rt().block_on(server.execute(Request::new(
        r#"{
            ping
            _entities(representations: [
                { __typename: "User", id: "7" },
                { __typename: "Product", id: "99" }
            ]) {
                ... on User { id displayName }
                ... on Product { id label }
            }
        }"#,
    )));
    assert!(
        entities_resp.errors.is_empty(),
        "{:?}",
        entities_resp.errors
    );
    assert_eq!(
        entities_resp.data.unwrap().to_json_string(),
        r#"{"ping":"pong","_entities":[{"id":"7","displayName":"U:USER-7"},{"id":"99","label":"wired:Product:99"}]}"#
    );
}

#[test]
fn wire_schema_merges_static_and_wired_entity_resolvers() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ping: Boolean! }
        type User @key(fields: "id") { id: ID! name: String! }
        type Product @key(fields: "id") { id: ID! label: String! }
    "#;

    let server = Server::builder()
        .sdl(sdl)
        .query("ping", |_| Ok(true))
        // Static entity resolver for User
        .entity("User", |_, rep| {
            let id = rep
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("?")
                .to_owned();
            Ok(Value::object([
                ("id", Value::from(id.as_str())),
                ("name", Value::from(format!("static-user-{id}"))),
            ]))
        })
        // Wired entity resolver for Product
        .wire_schema(|w| {
            assert!(w.has_entity_resolver("User"));
            assert!(!w.has_entity_resolver("Product"));
            w.entity("Product", |_, rep| {
                let id = rep
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_owned();
                Ok(Value::object([
                    ("id", Value::from(id.as_str())),
                    ("label", Value::from(format!("wired-product-{id}"))),
                ]))
            });
        })
        .build()
        .expect("merged static + wired entity resolvers should build");

    let resp = rt().block_on(server.execute(Request::new(
        r#"{
            _entities(representations: [
                { __typename: "User", id: "1" },
                { __typename: "Product", id: "2" }
            ]) {
                ... on User { id name }
                ... on Product { id label }
            }
        }"#,
    )));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"_entities":[{"id":"1","name":"static-user-1"},{"id":"2","label":"wired-product-2"}]}"#
    );
}

#[test]
fn wire_schema_federation_reserved_field_and_invalid_entity_diagnostics() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ping: Boolean! }
        type User @key(fields: "id") { id: ID! }
        type Plain { id: ID! }
    "#;

    let err = Server::builder()
        .sdl(sdl)
        .query("ping", |_| Ok(true))
        .wire_schema(|w| {
            w.sync_resolver("Query", "_service", |_| Ok(Value::Null));
            w.sync_resolver("Query", "_entities", |_| Ok(Value::Null));
            w.entity("Plain", |_, rep| Ok(rep.into_value()));
            w.entity_loader::<UserLoader>("User", "wrongKey");
        })
        .build()
        .unwrap_err();

    assert_eq!(
        err.diagnostics_with_code(DiagnosticCode::ReservedField)
            .count(),
        2,
        "{err}"
    );
    assert!(err.has(DiagnosticCode::NotAnEntityType), "{err}");
    assert!(err.has(DiagnosticCode::MissingLoader), "{err}");
    assert!(err.has(DiagnosticCode::NotAnEntityKey), "{err}");
}

// ---------------------------------------------------------------------------
// 7. `ServerBuilder::transformed_subgraph(TransformedSubgraph)`
// ---------------------------------------------------------------------------

#[test]
fn server_builder_transformed_subgraph_single_pass_with_wire_schema() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.9", import: ["@key", "@tag"])

        type Query {
            status: String!
        }

        type User @key(fields: "id") {
            id: ID!
            name: String! @tag(name: "storefront")
        }
    "#;

    let parsed: Result<_, artemis_server::FederationError> = TransformedSubgraph::from_sdl(sdl);
    let transformed = parsed.expect("valid federation SDL");
    // Caller can inspect SubgraphMetadata externally before building!
    assert!(transformed.metadata.entity("User").is_some());

    let reqs = Requirements {
        scalars: true,
        ..Requirements::default()
    };

    let server = Server::builder()
        .transformed_subgraph(transformed)
        .requirements(reqs)
        .cache_control(CacheControlOptions::new())
        .query("status", |_| Ok("ok"))
        .wire_schema(|w| {
            assert!(w.is_federated());
            assert!(w.federation_metadata().unwrap().entity("User").is_some());
            w.entity_from_representation("User");
            w.sync_resolver("User", "name", |ctx| {
                let id = ctx.parent_field::<String>("id")?;
                Ok(format!("Name-{id}"))
            });
        })
        .build()
        .expect("transformed_subgraph + wire_schema + scalars requirement should build");

    let resp = rt().block_on(server.execute(Request::new(
        r#"{
            status
            _service { sdl }
            _entities(representations: [{ __typename: "User", id: "42" }]) {
                ... on User { id name }
            }
        }"#,
    )));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    let data = resp.data.unwrap();
    let obj = data.as_object().unwrap();
    assert_eq!(obj.get("status").and_then(Value::as_str), Some("ok"));
    assert!(
        obj.get("_service")
            .and_then(Value::as_object)
            .and_then(|s| s.get("sdl"))
            .and_then(Value::as_str)
            .unwrap()
            .contains("type User @key")
    );
    assert_eq!(
        obj.get("_entities").unwrap().to_json_string(),
        r#"[{"id":"42","name":"Name-42"}]"#
    );
}

#[test]
fn server_builder_transformed_subgraph_rejects_conflicts_and_federation_off() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ok: Boolean! }
        type User @key(fields: "id") { id: ID! }
    "#;

    // Combining with `.sdl(...)` fails cleanly with ConflictingSchemaSource.
    let t1 = TransformedSubgraph::from_sdl(sdl).unwrap();
    let err = Server::builder()
        .transformed_subgraph(t1)
        .sdl("type Query { other: Boolean }")
        .build()
        .unwrap_err();
    assert!(err.has(DiagnosticCode::ConflictingSchemaSource), "{err}");

    // Calling `transformed_subgraph` twice fails with ConflictingSchemaSource.
    let t2a = TransformedSubgraph::from_sdl(sdl).unwrap();
    let t2b = TransformedSubgraph::from_sdl(sdl).unwrap();
    let err2 = Server::builder()
        .transformed_subgraph(t2a)
        .transformed_subgraph(t2b)
        .build()
        .unwrap_err();
    assert!(err2.has(DiagnosticCode::ConflictingSchemaSource), "{err2}");

    // Combining with `FederationMode::Off` fails with FederationDisabled.
    let t3 = TransformedSubgraph::from_sdl(sdl).unwrap();
    let err3 = Server::builder()
        .transformed_subgraph(t3)
        .federation(FederationMode::Off)
        .build()
        .unwrap_err();
    assert!(err3.has(DiagnosticCode::FederationDisabled), "{err3}");
}

#[test]
fn transformed_subgraph_service_sdl_declares_injected_cache_control() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ok: Boolean! @cacheControl(maxAge: 60) }
        type User @key(fields: "id") { id: ID! }
    "#;
    let build = |builder: artemis_server::ServerBuilder| {
        builder
            .cache_control(CacheControlOptions::new())
            .query("ok", |_| Ok(true))
            .entity_from_representation("User")
            .build()
            .expect("valid subgraph")
    };
    let from_sdl = build(Server::builder().sdl(sdl));
    let transformed = TransformedSubgraph::from_sdl(sdl).expect("valid federation SDL");
    let from_transformed = build(Server::builder().transformed_subgraph(transformed));

    let served = from_transformed.service_sdl().unwrap();
    assert!(served.contains("directive @cacheControl"), "{served}");
    assert_eq!(from_sdl.service_sdl(), Some(served));
}

#[test]
fn wired_entity_with_invalid_key_is_not_also_reported_missing() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ok: Boolean! }
        type User @key(fields: "id") { id: ID! }
    "#;
    let err = Server::builder()
        .sdl(sdl)
        .query("ok", |_| Ok(true))
        .loader(UserLoader)
        .wire_schema(|w| {
            w.entity_loader::<UserLoader>("User", "wrongKey");
        })
        .build()
        .unwrap_err();
    assert!(err.has(DiagnosticCode::NotAnEntityKey), "{err}");
    assert!(!err.has(DiagnosticCode::MissingEntityResolver), "{err}");
}

#[test]
fn service_sdl_field_is_reserved() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ok: Boolean! }
    "#;

    let err = Server::builder()
        .sdl(sdl)
        .query("ok", |_| Ok(true))
        .wire_schema(|w| {
            assert!(w.has_resolver("_Service", "sdl"));
            w.sync_resolver("_Service", "sdl", |_| Ok("hijacked"));
        })
        .build()
        .unwrap_err();
    assert!(err.has(DiagnosticCode::ReservedField), "{err}");

    // A pre-transformed document declares `_Service`, so static registrations
    // can name it too.
    let transformed = TransformedSubgraph::from_sdl(sdl).expect("valid federation SDL");
    let err = Server::builder()
        .transformed_subgraph(transformed)
        .query("ok", |_| Ok(true))
        .sync_resolver("_Service", "sdl", |_| Ok("hijacked"))
        .build()
        .unwrap_err();
    assert!(err.has(DiagnosticCode::ReservedField), "{err}");
}

// ---------------------------------------------------------------------------
// 8. `SchemaWiringContext::ignore_field` & `ignore_entity`
// ---------------------------------------------------------------------------

#[test]
fn wire_schema_ignore_field_and_ignore_entity_suppress_requirements_without_registering_resolvers()
{
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

        type Query {
            owned: String!
            ignoredRoot: String
            foreignLookup(id: ID!): ForeignStub
        }

        type Subscription {
            ignoredEvents: String
        }

        type OwnedEntity @key(fields: "id") {
            id: ID!
            ignoredArg(x: Int): String
        }

        type IgnoredEntity @key(fields: "id") {
            id: ID!
        }

        type ForeignStub @key(fields: "id", resolvable: false) {
            id: ID!
        }
    "#;

    let server = Server::builder()
        .sdl(sdl)
        .query("owned", |_| Ok("hello"))
        .entity_from_representation("OwnedEntity")
        .wire_schema(|w| {
            // Ignoring a field does NOT mark it as having a resolver, is
            // idempotent, and does not conflict with an explicit resolver.
            w.ignore_field("Query", "ignoredRoot");
            w.ignore_field("Query", "ignoredRoot");
            assert!(!w.has_resolver("Query", "ignoredRoot"));

            // Ignoring an already-resolved field is a harmless no-op.
            w.ignore_field("Query", "owned");

            // Inspecting return type / federation metadata during the single
            // wiring pass to ignore fields returning foreign stubs.
            let meta = w.federation_metadata().expect("federated");
            for obj in w.schema().object_types() {
                for field in obj.fields.values() {
                    if meta
                        .entity(field.ty.named_type())
                        .is_some_and(|e| !e.is_resolvable())
                    {
                        w.ignore_field(&obj.name, &field.name);
                    }
                }
            }

            // Ignore a non-root field with arguments and a root subscription field.
            w.ignore_field("OwnedEntity", "ignoredArg");
            w.ignore_field("Subscription", "ignoredEvents");
            assert!(!w.has_subscribe_resolver("Subscription", "ignoredEvents"));

            // Ignore a resolvable entity (idempotently) and an unresolvable
            // entity stub (also accepted without error).
            w.ignore_entity("IgnoredEntity");
            w.ignore_entity("IgnoredEntity");
            w.ignore_entity("ForeignStub");
            assert!(!w.has_entity_resolver("IgnoredEntity"));
        })
        .build()
        .expect("ignored fields and entities satisfy Requirements::default()");

    // No runtime resolver was registered for `Query.ignoredRoot` or
    // `OwnedEntity.ignoredArg`: `Query.owned` resolves normally while
    // `Query.ignoredRoot` falls through to default property lookup (null).
    assert!(
        server
            .schema()
            .resolvers()
            .field_resolver("Query", "ignoredRoot")
            .is_none()
    );
    assert!(
        server
            .schema()
            .resolvers()
            .field_resolver("OwnedEntity", "ignoredArg")
            .is_none()
    );
    assert!(
        server
            .schema()
            .resolvers()
            .subscription_resolver("Subscription", "ignoredEvents")
            .is_none()
    );

    let resp = rt().block_on(server.execute(Request::new("{ owned ignoredRoot }")));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"owned":"hello","ignoredRoot":null}"#
    );
}

#[test]
fn wire_schema_ignore_field_does_not_suppress_orphaned_subscription_event() {
    let sdl = r"
        type Query { ok: Boolean! }
        type Subscription { ticks: Int! }
    ";

    // Static `subscription_event` without a subscribe resolver.
    let err = Server::builder()
        .sdl(sdl)
        .query("ok", |_| Ok(true))
        .subscription_event("ticks", |ctx| Ok(ctx.parent_value().clone()))
        .wire_schema(|w| {
            w.ignore_field("Subscription", "ticks");
        })
        .build()
        .unwrap_err();
    assert!(err.has(DiagnosticCode::MissingSubscribeResolver), "{err}");

    // Wired `subscription_event` without a subscribe resolver.
    let wired_err = Server::builder()
        .sdl(sdl)
        .query("ok", |_| Ok(true))
        .wire_schema(|w| {
            w.ignore_field("Subscription", "ticks");
            w.subscription_event("ticks", |ctx| Ok(ctx.parent_value().clone()));
        })
        .build()
        .unwrap_err();
    assert!(
        wired_err.has(DiagnosticCode::MissingSubscribeResolver),
        "{wired_err}"
    );
}

#[test]
fn wire_schema_ignore_field_and_entity_validate_coordinates() {
    let fed_sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ok: Boolean! }
        interface Node { id: ID! }
        type User implements Node @key(fields: "id") { id: ID! name: String! }
        type Plain { id: ID! }
    "#;

    let err = Server::builder()
        .sdl(fed_sdl)
        .query("ok", |_| Ok(true))
        .entity_from_representation("User")
        .wire_schema(|w| {
            // Bogus field coordinates
            w.ignore_field("Ghost", "field");
            w.ignore_field("Ghost", "field"); // deduplicated
            w.ignore_field("Node", "id");
            w.ignore_field("User", "nmae");
            w.ignore_field("Query", "_service");
            // Bogus entity coordinates
            w.ignore_entity("Usr");
            w.ignore_entity("Usr"); // deduplicated
            w.ignore_entity("Plain");
        })
        .build()
        .unwrap_err();

    assert_eq!(
        err.diagnostics_with_code(DiagnosticCode::UnknownType)
            .count(),
        1,
        "{err}"
    );
    assert_eq!(
        err.diagnostics_with_code(DiagnosticCode::NotAnObjectType)
            .count(),
        1,
        "{err}"
    );
    assert_eq!(
        err.diagnostics_with_code(DiagnosticCode::UnknownField)
            .count(),
        1,
        "{err}"
    );
    assert_eq!(
        err.diagnostics_with_code(DiagnosticCode::ReservedField)
            .count(),
        1,
        "{err}"
    );
    assert_eq!(
        err.diagnostics_with_code(DiagnosticCode::NotAnEntityType)
            .count(),
        2,
        "{err}"
    );

    let field_msg = err
        .diagnostics_with_code(DiagnosticCode::UnknownField)
        .next()
        .unwrap();
    assert_eq!(field_msg.coordinate.as_deref(), Some("User.nmae"));
    assert!(
        field_msg.message.contains("Did you mean \"name\"?"),
        "{err}"
    );

    let entity_msgs: Vec<_> = err
        .diagnostics_with_code(DiagnosticCode::NotAnEntityType)
        .collect();
    assert_eq!(entity_msgs[0].coordinate.as_deref(), Some("Usr"));
    assert!(
        entity_msgs[0].message.contains("Did you mean \"User\"?"),
        "{err}"
    );
    assert_eq!(entity_msgs[1].coordinate.as_deref(), Some("Plain"));
    assert!(entity_msgs[1].message.contains("no @key"), "{err}");

    // `ignore_entity` on a plain (non-federated) schema emits `FederationDisabled`.
    let plain_err = Server::builder()
        .sdl("type Query { ok: Boolean! } type User { id: ID! }")
        .query("ok", |_| Ok(true))
        .wire_schema(|w| {
            w.ignore_entity("User");
        })
        .build()
        .unwrap_err();
    assert!(
        plain_err.has(DiagnosticCode::FederationDisabled),
        "{plain_err}"
    );
}

#[test]
fn wire_schema_ignore_composes_with_explicit_resolvers_and_schema_predicates() {
    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

        type Query {
            resolvedAfterIgnore: String!
            wiredIgnored: String
            predicateIgnored: ForeignStub
        }

        type StaticEntity @key(fields: "id") { id: ID! }
        type WiredEntity @key(fields: "id") { id: ID! label: String! }
        type WiredIgnoredEntity @key(fields: "id") { id: ID! }
        type PredicateIgnoredEntity @key(fields: "id") { id: ID! skipMe: Boolean }
        type ForeignStub @key(fields: "id", resolvable: false) { id: ID! }
    "#;

    let req = Requirements::default()
        .ignore_field_with_schema(|ctx, _obj, field| {
            ctx.federation_metadata()
                .and_then(|m| m.entity(field.ty.named_type()))
                .is_some_and(|e| !e.is_resolvable())
        })
        .ignore_entity_with_schema(|ctx, obj| {
            ctx.schema()
                .object_type(&obj.name)
                .is_some_and(|o| o.fields.contains_key("skipMe"))
        });

    let server = Server::builder()
        .sdl(sdl)
        .requirements(req)
        .entity_from_representation("StaticEntity")
        .wire_schema(|w| {
            // Ignoring a field before wiring it (and ignoring entities that
            // have static or wired resolvers) must not conflict.
            w.ignore_field("Query", "resolvedAfterIgnore");
            w.query("resolvedAfterIgnore", |_| Ok("from-resolver"));
            w.ignore_field("Query", "wiredIgnored");

            w.ignore_entity("StaticEntity");
            w.ignore_entity("WiredEntity");
            w.entity("WiredEntity", |_, rep| {
                let id = rep
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_owned();
                Ok(Value::object([
                    ("id", Value::from(id.as_str())),
                    ("label", Value::from(format!("wired-{id}"))),
                ]))
            });
            w.ignore_entity("WiredIgnoredEntity");
        })
        .build()
        .expect("wire_schema ignore helpers compose cleanly with resolvers and schema predicates");

    let resp = rt().block_on(server.execute(Request::new(
        r#"{
            resolvedAfterIgnore
            wiredIgnored
            _entities(representations: [
                { __typename: "StaticEntity", id: "1" },
                { __typename: "WiredEntity", id: "2" }
            ]) {
                ... on StaticEntity { id }
                ... on WiredEntity { id label }
            }
        }"#,
    )));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"resolvedAfterIgnore":"from-resolver","wiredIgnored":null,"_entities":[{"id":"1"},{"id":"2","label":"wired-2"}]}"#
    );

    // Invalid SDL skips `wire_schema` and drops held requirements rather than
    // reporting spurious diagnostics.
    let invalid_err = Server::builder()
        .sdl("type Query { broken: MissingType missingResolver: Int }")
        .wire_schema(|w| {
            w.ignore_field("Query", "missingResolver");
        })
        .build()
        .unwrap_err();
    assert_eq!(invalid_err.diagnostics.len(), 1, "{invalid_err}");
    assert!(
        invalid_err.has(DiagnosticCode::InvalidSchema),
        "{invalid_err}"
    );
}

struct WiredDetachedResolver {
    prefix: String,
    calls: std::sync::atomic::AtomicUsize,
}

impl artemis_server::DetachedCoreFieldResolver for WiredDetachedResolver {
    fn resolve_detached<'a>(&'a self, ctx: ResolveContext<'_>) -> ResolveFuture<'a> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if ctx.field_def.name == "readyField" {
            return ResolveFuture::ready_value(Ok(Value::String(format!("{}ready", self.prefix))));
        }
        let id = ctx
            .parent
            .as_object()
            .and_then(|o| o.get("id"))
            .and_then(Value::as_str)
            .unwrap_or(ctx.field_def.name.as_str())
            .to_owned();
        if id == "1" {
            return ResolveFuture::ready_value(Ok(Value::String(format!("{}hit:1", self.prefix))));
        }
        ResolveFuture::pending_value(async move {
            tokio::task::yield_now().await;
            Ok(Value::String(format!("{}async:{id}", self.prefix)))
        })
    }
}

#[test]
fn wire_schema_detached_resolver_impl_executes_satisfies_requirements_and_wraps_directives() {
    use std::sync::atomic::AtomicUsize;

    use artemis_server::DetachedCoreFieldResolver;

    let shared = Arc::new(WiredDetachedResolver {
        prefix: "w:".to_owned(),
        calls: AtomicUsize::new(0),
    });
    let dyn_shared: Arc<dyn DetachedCoreFieldResolver> = Arc::clone(&shared) as _;

    let sdl = r"
        directive @upper on FIELD_DEFINITION
        type Query {
            readyField: String! @upper
            pendingField: String! @upper
            items: [Item!]!
        }
        type Item {
            id: ID!
            label: String! @upper
        }
    ";

    let server = Server::builder()
        .sdl(sdl)
        .requirements(Requirements::default())
        .directive("upper", |_site: &DirectiveSite<'_>, inner| {
            Ok(Arc::new(UpperWrapper(inner)) as Arc<dyn FieldResolver>)
        })
        .wire_schema({
            let shared = Arc::clone(&shared);
            let dyn_shared = Arc::clone(&dyn_shared);
            move |w| {
                assert!(!w.has_resolver("Query", "readyField"));
                w.detached_resolver_impl("Query", "readyField", Arc::clone(&shared));
                assert!(w.has_resolver("Query", "readyField"));

                w.detached_resolver_impl("Query", "pendingField", Arc::clone(&dyn_shared));
                w.sync_resolver("Query", "items", |_| {
                    Ok(vec![
                        Value::object([("id", Value::from("1"))]),
                        Value::object([("id", Value::from("2"))]),
                    ])
                });
                w.detached_resolver_impl(
                    "Item",
                    "label",
                    WiredDetachedResolver {
                        prefix: "item:".to_owned(),
                        calls: AtomicUsize::new(0),
                    },
                );
            }
        })
        .build()
        .expect("SchemaWiringContext::detached_resolver_impl satisfies Requirements::default()");

    let resp = rt().block_on(server.execute(Request::new(
        "{ readyField pendingField items { id label } }",
    )));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"readyField":"W:READY","pendingField":"W:ASYNC:PENDINGFIELD","items":[{"id":"1","label":"ITEM:HIT:1"},{"id":"2","label":"ITEM:ASYNC:2"}]}"#
    );
    assert_eq!(shared.calls.load(Ordering::SeqCst), 2);

    // Invalid coordinates and duplicates registered via `SchemaWiringContext::detached_resolver_impl`
    // surface structured diagnostics.
    let err = Server::builder()
        .sdl("type Query { ok: String! }")
        .query("ok", |_| Ok("static"))
        .wire_schema(|w| {
            w.detached_resolver_impl(
                "Query",
                "ok",
                WiredDetachedResolver {
                    prefix: "dup:".to_owned(),
                    calls: AtomicUsize::new(0),
                },
            );
            w.detached_resolver_impl(
                "Query",
                "missing",
                WiredDetachedResolver {
                    prefix: "bad:".to_owned(),
                    calls: AtomicUsize::new(0),
                },
            );
        })
        .build()
        .unwrap_err();
    assert!(err.has(DiagnosticCode::DuplicateResolver), "{err}");
    assert!(err.has(DiagnosticCode::UnknownField), "{err}");
}

struct AssertDetachedOnly {
    inner: Arc<dyn FieldResolver>,
    ready_hits: Arc<std::sync::atomic::AtomicUsize>,
    pending_hits: Arc<std::sync::atomic::AtomicUsize>,
}

impl FieldResolver for AssertDetachedOnly {
    fn resolve<'a>(&'a self, _ctx: ResolveContext<'a>) -> ResolveFuture<'a> {
        panic!(
            "MapResult directive wrapper must keep detached_resolver_impl on resolve_detached_borrowed"
        );
    }

    fn resolve_detached_borrowed<'a>(
        &'a self,
        ctx: ResolveContext<'_>,
    ) -> Option<ResolveFuture<'a>> {
        let fut = self.inner.resolve_detached_borrowed(ctx)?;
        match &fut {
            ResolveFuture::Ready(_) => {
                self.ready_hits.fetch_add(1, Ordering::SeqCst);
            }
            ResolveFuture::Pending(_) => {
                self.pending_hits.fetch_add(1, Ordering::SeqCst);
            }
        }
        Some(fut)
    }
}

#[test]
fn wire_schema_detached_resolver_impl_sees_static_has_resolver_and_preserves_detached_path_under_map_result()
 {
    use std::sync::atomic::AtomicUsize;

    use artemis_server::MapResult;

    let ready_hits = Arc::new(AtomicUsize::new(0));
    let pending_hits = Arc::new(AtomicUsize::new(0));
    let seen_static_has_resolver = Arc::new(AtomicBool::new(false));

    let sdl = r"
        directive @shout on FIELD_DEFINITION
        type Query {
            staticDetached: String! @shout
            readyField: String! @shout
            pendingField: String! @shout
        }
    ";

    let server = Server::builder()
        .sdl(sdl)
        .requirements(Requirements::default())
        .detached_resolver_impl(
            "Query",
            "staticDetached",
            WiredDetachedResolver {
                prefix: "static:".to_owned(),
                calls: AtomicUsize::new(0),
            },
        )
        .directive("shout", {
            let ready_hits = Arc::clone(&ready_hits);
            let pending_hits = Arc::clone(&pending_hits);
            move |_site: &DirectiveSite<'_>, inner| {
                let spy: Arc<dyn FieldResolver> = Arc::new(AssertDetachedOnly {
                    inner,
                    ready_hits: Arc::clone(&ready_hits),
                    pending_hits: Arc::clone(&pending_hits),
                });
                Ok(Arc::new(MapResult::new(spy, |res| {
                    res.map(|v| match v {
                        Value::String(s) => Value::String(s.to_uppercase()),
                        other => other,
                    })
                })) as Arc<dyn FieldResolver>)
            }
        })
        .wire_schema({
            let seen_static_has_resolver = Arc::clone(&seen_static_has_resolver);
            move |w| {
                seen_static_has_resolver
                    .store(w.has_resolver("Query", "staticDetached"), Ordering::SeqCst);
                w.detached_resolver_impl(
                    "Query",
                    "readyField",
                    WiredDetachedResolver {
                        prefix: "w:".to_owned(),
                        calls: AtomicUsize::new(0),
                    },
                );
                w.detached_resolver_impl(
                    "Query",
                    "pendingField",
                    WiredDetachedResolver {
                        prefix: "w:".to_owned(),
                        calls: AtomicUsize::new(0),
                    },
                );
            }
        })
        .build()
        .expect("static + wired detached_resolver_impl build cleanly with MapResult");

    assert!(seen_static_has_resolver.load(Ordering::SeqCst));

    let resp =
        rt().block_on(server.execute(Request::new("{ staticDetached readyField pendingField }")));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"staticDetached":"STATIC:ASYNC:STATICDETACHED","readyField":"W:READY","pendingField":"W:ASYNC:PENDINGFIELD"}"#
    );
    // readyField hits Ready (1); staticDetached + pendingField hit Pending (2),
    // all via `resolve_detached_borrowed` through `MapResult`.
    assert_eq!(ready_hits.load(Ordering::SeqCst), 1);
    assert_eq!(pending_hits.load(Ordering::SeqCst), 2);
}
