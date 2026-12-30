//! `artemis-server` integration tests for `ServerBuilder::cache_control`,
//! `@cacheControl` SDL auto-injection, response-header forwarding, and
//! `Ctx::set_cache_hint` / `EntityCtx::set_cache_hint`.
//!
//! Core `@cacheControl` aggregation rules are covered in `artemis-core`.

use artemis_server::{
    CACHE_CONTROL_DIRECTIVE_SDL, CacheControlOptions, CacheHint, Ctx, Error, OrderedMap, Request,
    Server, Value, stream,
};

fn cache_control_header(resp: &artemis_server::Response) -> Option<&str> {
    resp.headers.get("cache-control")
}

#[tokio::test]
async fn server_builder_auto_injects_cache_control_directive_and_wires_options() {
    // 1. Plain SDL without `@cacheControl` declaration gets both the directive
    //    and `CacheControlScope` injected automatically.
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                post: Post @cacheControl(maxAge: 60)
                secret: String! @cacheControl(maxAge: 30, scope: PRIVATE)
            }
            type Post {
                id: ID!
                views: Int! @cacheControl(maxAge: 10)
            }
            ",
        )
        .cache_control(
            CacheControlOptions::new()
                .include_extension(true)
                .set_http_header(true),
        )
        .query("post", |_| {
            Ok(Value::object([
                ("id", Value::from("1")),
                ("views", Value::Int(42)),
            ]))
        })
        .query("secret", |_| Ok("shh"))
        .build()
        .expect("valid server");

    let resp = server.execute(Request::new("{ post { id views } }")).await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));
    assert!(resp.extensions.contains_key("cacheControl"));

    let resp = server.execute(Request::new("{ post { id } secret }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=30, private"));

    // 2. Schema declaring only `enum CacheControlScope` gets only the directive.
    let scope_only = Server::builder()
        .sdl(
            r"
            enum CacheControlScope { PUBLIC PRIVATE }
            type Query { hello: String! @cacheControl(maxAge: 30, scope: PRIVATE) }
            ",
        )
        .cache_control(
            CacheControlOptions::new()
                .include_extension(true)
                .set_http_header(false),
        )
        .query("hello", |_| Ok("world"))
        .build()
        .expect("valid server");
    let resp = scope_only.execute(Request::new("{ hello }")).await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);
    assert!(resp.extensions.contains_key("cacheControl"));
}

#[tokio::test]
async fn resolver_explicit_cache_control_header_interaction() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                item(hdr: String): String! @cacheControl(maxAge: 60)
                uncached(hdr: String!): String!
            }
            ",
        )
        .cache_control(CacheControlOptions::new())
        .query("item", |ctx| {
            if let Some(hdr) = ctx.arg::<Option<String>>("hdr")? {
                ctx.set_response_header("cache-control", hdr);
            }
            Ok("ok")
        })
        .query("uncached", |ctx| {
            let hdr: String = ctx.arg("hdr")?;
            ctx.set_response_header("cache-control", hdr);
            Ok("ok")
        })
        .build()
        .expect("valid server");

    // Non-plugin-form header is preserved untouched.
    let resp = server
        .execute(Request::new(r#"{ item(hdr: "no-store") }"#))
        .await;
    assert_eq!(cache_control_header(&resp), Some("no-store"));

    // Plugin-form resolver header merges conservatively with computed policy.
    let resp = server
        .execute(Request::new(r#"{ item(hdr: "max-age=30, private") }"#))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=30, private"));

    let resp = server
        .execute(Request::new(r#"{ item(hdr: "max-age=120, public") }"#))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));

    let resp = server
        .execute(Request::new(r#"{ uncached(hdr: "max-age=120, public") }"#))
        .await;
    assert_eq!(cache_control_header(&resp), None);
}

#[tokio::test]
async fn ctx_set_cache_hint_forwards_from_sync_and_async_resolvers() {
    async fn resolve_async_item(ctx: &Ctx<'_>) -> Result<&'static str, Error> {
        tokio::task::yield_now().await;
        let mode: String = ctx.arg("mode")?;
        match mode.as_str() {
            "lower" => ctx.set_cache_hint(CacheHint::new().max_age(10)),
            "both" => {
                ctx.set_cache_hint(CacheHint::new().max_age(25));
                ctx.set_cache_hint(CacheHint::private());
                ctx.set_cache_hint(CacheHint::new());
            }
            "overwrite" => {
                ctx.set_cache_hint(CacheHint::new().max_age(40));
                ctx.set_cache_hint(CacheHint::new().max_age(12));
            }
            _ => {}
        }
        Ok("ok")
    }

    let server = Server::builder()
        .sdl(
            r"
            type Query {
                item(lowStock: Boolean!): String! @cacheControl(maxAge: 60)
                privateItem(makePublic: Boolean!): String! @cacheControl(maxAge: 60, scope: PRIVATE)
                unannotatedRoot(cacheable: Boolean!): String!
                asyncItem(mode: String!): String! @cacheControl(maxAge: 60, scope: PUBLIC)
            }
            ",
        )
        .cache_control(CacheControlOptions::new().include_extension(true))
        .query("item", |ctx| {
            if ctx.arg::<bool>("lowStock")? {
                ctx.set_cache_hint(CacheHint::new().max_age(10));
            }
            Ok("sku-1")
        })
        .query("privateItem", |ctx| {
            if ctx.arg::<bool>("makePublic")? {
                ctx.set_cache_hint(CacheHint::public());
            }
            Ok("priv")
        })
        .query("unannotatedRoot", |ctx| {
            if ctx.arg::<bool>("cacheable")? {
                ctx.set_cache_hint(CacheHint::max_age_only(45));
            }
            Ok("root")
        })
        .query_async_fn("asyncItem", resolve_async_item)
        .build()
        .expect("valid server");

    let resp = server
        .execute(Request::new("{ item(lowStock: true) }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));

    let resp = server
        .execute(Request::new("{ privateItem(makePublic: true) }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));

    let resp = server
        .execute(Request::new("{ unannotatedRoot(cacheable: true) }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=45, public"));

    let resp = server
        .execute(Request::new(r#"{ asyncItem(mode: "both") }"#))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=25, private"));

    let resp = server
        .execute(Request::new(r#"{ asyncItem(mode: "overwrite") }"#))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=12, public"));
}

#[tokio::test]
async fn entity_ctx_set_cache_hint_and_federated_headers() {
    let server = Server::builder()
        .sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@key"])

            type Product @key(fields: "id") @cacheControl(maxAge: 60, scope: PUBLIC) {
                id: ID!
                name: String!
            }

            type UnannotatedEntity @key(fields: "id") {
                id: ID!
            }
            "#,
        )
        .cache_control(CacheControlOptions::new().include_extension(true))
        .entity("Product", |ectx, rep| {
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
            match id {
                "flash" => {
                    ectx.set_response_header("x-entity", "product");
                    ectx.set_cache_hint(CacheHint::new().max_age(10));
                }
                "personal" => ectx.set_cache_hint(CacheHint::private()),
                "uncacheable" => ectx.set_cache_hint(CacheHint::no_cache()),
                "relaxed" => ectx.set_cache_hint(CacheHint::new().max_age(60)),
                _ => {}
            }
            Ok(Value::object([
                ("id", Value::from(id)),
                ("name", Value::from("Widget")),
            ]))
        })
        .entity("UnannotatedEntity", |ectx, rep| {
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
            if id == "dynamic" {
                ectx.set_cache_hint(CacheHint::max_age_only(30));
            }
            Ok(Value::object([("id", Value::from(id))]))
        })
        .build()
        .expect("valid federated server");

    let run_entities = |reps: Value, selection: &str| {
        let mut vars = OrderedMap::new();
        vars.insert("reps".to_owned(), reps);
        let query = format!(
            "query($reps: [_Any!]!) {{ _entities(representations: $reps) {{ {selection} }} }}"
        );
        server.execute(Request::new(query).variables(vars))
    };

    let make_entity = |ty: &str, id: &str| {
        Value::object([("__typename", Value::from(ty)), ("id", Value::from(id))])
    };

    // Entity resolver lowers maxAge and sets response header.
    let resp = run_entities(
        Value::List(vec![make_entity("Product", "flash")]),
        "... on Product { id name }",
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));
    assert_eq!(resp.headers.get("x-entity"), Some("product"));
    let hints = resp
        .extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .and_then(|o| o.get("hints"))
        .and_then(Value::as_list)
        .expect("hints");
    assert_eq!(
        hints[0].to_json_string(),
        r#"{"path":["_entities",0],"maxAge":10,"scope":"PUBLIC"}"#
    );

    // Scope flip to PRIVATE preserves static maxAge; no_cache omits header.
    let resp = run_entities(
        Value::List(vec![make_entity("Product", "personal")]),
        "... on Product { id }",
    )
    .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, private"));
    let resp = run_entities(
        Value::List(vec![make_entity("Product", "uncacheable")]),
        "... on Product { id }",
    )
    .await;
    assert_eq!(cache_control_header(&resp), None);

    // Multiple representations in one batch combine conservatively (10 beats 60).
    let resp = run_entities(
        Value::List(vec![
            make_entity("Product", "flash"),
            make_entity("Product", "relaxed"),
        ]),
        "... on Product { id }",
    )
    .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));

    // Unannotated entity dynamically opting into max_age(30).
    let resp = run_entities(
        Value::List(vec![make_entity("UnannotatedEntity", "dynamic")]),
        "... on UnannotatedEntity { id }",
    )
    .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=30, public"));
}

#[tokio::test]
async fn dynamic_cache_hint_is_noop_without_instrumentation_and_on_mutations_subscriptions() {
    // 1. Without `ServerBuilder::cache_control`: calling `set_cache_hint` on
    //    `Ctx` and `EntityCtx` is a safe no-op.
    let plain = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@key"])
            type Query { hello: String! }
            type Product @key(fields: "id") { id: ID! }
            "#,
        )
        .query("hello", |ctx| {
            ctx.set_cache_hint(CacheHint::new().max_age(60));
            Ok("world")
        })
        .entity("Product", |ectx, rep| {
            ectx.set_cache_hint(CacheHint::new().max_age(30));
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
            Ok(Value::object([("id", Value::from(id))]))
        })
        .build()
        .expect("valid server");

    let resp = plain.execute(Request::new("{ hello }")).await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);
    assert!(!resp.extensions.contains_key("cacheControl"));

    let mut vars = OrderedMap::new();
    vars.insert(
        "reps".to_owned(),
        Value::List(vec![Value::object([
            ("__typename", Value::from("Product")),
            ("id", Value::from("1")),
        ])]),
    );
    let resp = plain
        .execute(
            Request::new(
                "query($reps: [_Any!]!) { _entities(representations: $reps) { ... on Product { id } } }",
            )
            .variables(vars),
        )
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);

    // 2. With `cache_control` installed: mutations and subscriptions ignore hints.
    let with_cc = Server::builder()
        .sdl(
            r"
            type Query { ping: String! @cacheControl(maxAge: 60) }
            type Mutation { doWork: String! @cacheControl(maxAge: 60) }
            type Subscription { ticks: Int! @cacheControl(maxAge: 60) }
            ",
        )
        .cache_control(CacheControlOptions::new().include_extension(true))
        .query("ping", |_| Ok("pong"))
        .mutation("doWork", |ctx| {
            ctx.set_cache_hint(CacheHint::new().max_age(120));
            Ok("done")
        })
        .subscription("ticks", |_| Ok(stream::iter([1_i64])))
        .subscription_event("ticks", |ctx| {
            ctx.set_cache_hint(CacheHint::new().max_age(120));
            Ok(ctx.parent_value().clone())
        })
        .build()
        .expect("valid server");

    let mut_resp = with_cc.execute(Request::new("mutation { doWork }")).await;
    assert!(mut_resp.is_ok());
    assert_eq!(cache_control_header(&mut_resp), None);
    assert!(!mut_resp.extensions.contains_key("cacheControl"));

    let mut sub = with_cc
        .subscribe(Request::new("subscription { ticks }"))
        .await
        .expect("subscribed");
    let event = sub.next().await.expect("event");
    assert_eq!(cache_control_header(&event), None);
    assert!(!event.extensions.contains_key("cacheControl"));
}
