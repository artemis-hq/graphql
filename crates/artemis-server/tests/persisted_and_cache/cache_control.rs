//! Unit and integration tests for Apollo `@cacheControl` calculation,
//! `CacheControlInstrumentation`, and resolver/instrumentation response headers.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::{
    ExecutionRequest, Instrumentation, InstrumentationPhases, SchemaBuilder, ValidateContext,
    ValidateResult, ValidationCacheability, execute,
};
use artemis_server::{
    CACHE_CONTROL_DIRECTIVE_SDL, CacheControlInstrumentation, CacheControlOptions,
    CacheControlScope, CacheHint, CachePolicy, Ctx, DocumentCache, Error, OrderedMap, Request,
    Server, Value, stream,
};

fn cache_control_header(resp: &artemis_server::Response) -> Option<&str> {
    resp.headers.get("cache-control")
}

#[tokio::test]
async fn max_age_min_aggregation_and_leaf_inheritance() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                post: Post @cacheControl(maxAge: 60)
                banner: String! @cacheControl(maxAge: 120)
                ephemeral: String! @cacheControl(maxAge: 15)
            }
            type Post {
                id: ID!
                title: String!
                status: Status!
                views: Int! @cacheControl(maxAge: 10)
            }
            enum Status { PUBLISHED DRAFT }
            ",
        )
        .cache_control(CacheControlOptions::new())
        .query("post", |_| {
            Ok(Value::object([
                ("id", Value::from("1")),
                ("title", Value::from("Hello")),
                ("status", Value::Enum("PUBLISHED".to_owned())),
                ("views", Value::Int(42)),
            ]))
        })
        .query("banner", |_| Ok("welcome"))
        .query("ephemeral", |_| Ok("now"))
        .build()
        .expect("valid server");

    // Scalar + enum leaf fields inherit parent's maxAge (60).
    let resp = server
        .execute(Request::new("{ post { id title status } }"))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));

    // Selecting `views` (maxAge: 10) restricts overall maxAge to min(60, 10) = 10.
    let resp = server
        .execute(Request::new("{ post { id title views } }"))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));

    // Multiple root fields take the minimum: min(60, 120, 15) = 15.
    let resp = server
        .execute(Request::new("{ post { id } banner ephemeral }"))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=15, public"));
}

#[tokio::test]
async fn private_scope_dominates_public() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                post: Post @cacheControl(maxAge: 60, scope: PUBLIC)
                viewer: Viewer @cacheControl(maxAge: 30)
            }
            type Post {
                id: ID!
                viewerBookmark: Boolean! @cacheControl(scope: PRIVATE)
            }
            type Viewer @cacheControl(maxAge: 45, scope: PRIVATE) {
                id: ID!
                email: String!
            }
            ",
        )
        .cache_control(CacheControlOptions::new())
        .query("post", |_| {
            Ok(Value::object([
                ("id", Value::from("1")),
                ("viewerBookmark", Value::Boolean(true)),
            ]))
        })
        .query("viewer", |_| {
            Ok(Value::object([
                ("id", Value::from("u1")),
                ("email", Value::from("a@example.com")),
            ]))
        })
        .build()
        .expect("valid server");

    // Public field only.
    let resp = server.execute(Request::new("{ post { id } }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));

    // Adding a non-root scalar with `scope: PRIVATE` inherits maxAge 60 and flips scope to PRIVATE.
    let resp = server
        .execute(Request::new("{ post { id viewerBookmark } }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, private"));

    // Mixing public root (60) + private type-level scope with field-level maxAge override (30).
    let resp = server
        .execute(Request::new("{ post { id } viewer { id email } }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=30, private"));
}

#[tokio::test]
async fn composite_default_zero_and_inherit_max_age_chains() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                post: Post @cacheControl(maxAge: 60)
                posts: [Post!]! @cacheControl(maxAge: 90)
                rootInherit: String! @cacheControl(inheritMaxAge: true)
            }
            type Post {
                id: ID!
                uncachedAuthor: Author
                inheritedAuthor: Author @cacheControl(inheritMaxAge: true)
                privateAuthor: Author @cacheControl(inheritMaxAge: true, scope: PRIVATE)
            }
            type Author {
                name: String!
                profile: Profile @cacheControl(inheritMaxAge: true)
            }
            type Profile {
                bio: String!
            }
            ",
        )
        .cache_control(CacheControlOptions::new())
        .query("post", |_| {
            let author = Value::object([
                ("name", Value::from("Ada")),
                ("profile", Value::object([("bio", Value::from("Math"))])),
            ]);
            Ok(Value::object([
                ("id", Value::from("1")),
                ("uncachedAuthor", author.clone()),
                ("inheritedAuthor", author.clone()),
                ("privateAuthor", author),
            ]))
        })
        .query("posts", |_| {
            let author = Value::object([
                ("name", Value::from("Ada")),
                ("profile", Value::object([("bio", Value::from("Math"))])),
            ]);
            Ok(Value::List(vec![Value::object([
                ("id", Value::from("1")),
                ("inheritedAuthor", author),
            ])]))
        })
        .query("rootInherit", |_| Ok("ok"))
        .build()
        .expect("valid server");

    // Unannotated composite field defaults to 0 -> header omitted (allow_zero_max_age = false).
    let resp = server
        .execute(Request::new("{ post { id uncachedAuthor { name } } }"))
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);

    // Multi-level inheritMaxAge chain inherits 60 all the way down.
    let resp = server
        .execute(Request::new(
            "{ post { id inheritedAuthor { name profile { bio } } } }",
        ))
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));

    // inheritMaxAge + scope: PRIVATE inherits 60 and marks response private.
    let resp = server
        .execute(Request::new("{ post { privateAuthor { name } } }"))
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), Some("max-age=60, private"));

    // Concrete list parent (`posts[0].inheritedAuthor.profile.bio`) inherits 90 across list index.
    let resp = server
        .execute(Request::new(
            "{ posts { id inheritedAuthor { name profile { bio } } } }",
        ))
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), Some("max-age=90, public"));

    // inheritMaxAge on a root field has no parent -> falls back to default_max_age (0 -> omitted).
    let resp = server.execute(Request::new("{ rootInherit }")).await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);
}

#[tokio::test]
async fn field_level_overrides_type_level() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                defaultUser: User
                longerUser: User @cacheControl(maxAge: 120)
                shorterUser: User @cacheControl(maxAge: 5)
                publicUser: User @cacheControl(maxAge: 120, scope: PUBLIC)
            }
            type User @cacheControl(maxAge: 30, scope: PRIVATE) {
                id: ID!
            }
            ",
        )
        .cache_control(CacheControlOptions::new())
        .query("defaultUser", |_| {
            Ok(Value::object([("id", Value::from("1"))]))
        })
        .query("longerUser", |_| {
            Ok(Value::object([("id", Value::from("1"))]))
        })
        .query("shorterUser", |_| {
            Ok(Value::object([("id", Value::from("1"))]))
        })
        .query("publicUser", |_| {
            Ok(Value::object([("id", Value::from("1"))]))
        })
        .build()
        .expect("valid server");

    let resp = server.execute(Request::new("{ defaultUser { id } }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=30, private"));

    // Field overrides maxAge upward (120) while inheriting type's scope (PRIVATE).
    let resp = server.execute(Request::new("{ longerUser { id } }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=120, private"));

    // Field overrides maxAge downward (5) while inheriting type's scope (PRIVATE).
    let resp = server.execute(Request::new("{ shorterUser { id } }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=5, private"));

    // Field overrides both maxAge and scope (PUBLIC overrides type's PRIVATE).
    let resp = server.execute(Request::new("{ publicUser { id } }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=120, public"));
}

#[tokio::test]
async fn default_max_age_and_allow_zero_max_age_options() {
    let sdl = r"
        type Query {
            plain: String!
            post: Post
            zero: String! @cacheControl(maxAge: 0)
            privateZero: String! @cacheControl(maxAge: 0, scope: PRIVATE)
        }
        type Post {
            id: ID!
            nested: Nested
        }
        type Nested {
            label: String!
        }
    ";

    // default_max_age = 45 applies to unannotated root fields and to
    // unannotated non-root composite fields (Apollo's `defaultMaxAge`).
    let with_default = Server::builder()
        .sdl(sdl)
        .cache_control(CacheControlOptions::new().default_max_age(45))
        .query("plain", |_| Ok("ok"))
        .query("post", |_| {
            Ok(Value::object([
                ("id", Value::from("1")),
                ("nested", Value::object([("label", Value::from("x"))])),
            ]))
        })
        .query("zero", |_| Ok("z"))
        .query("privateZero", |_| Ok("pz"))
        .build()
        .expect("valid server");

    let resp = with_default.execute(Request::new("{ plain }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=45, public"));

    let resp = with_default.execute(Request::new("{ post { id } }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=45, public"));

    // Unannotated composite child (`nested`) also gets default_max_age.
    let resp = with_default
        .execute(Request::new("{ post { id nested { label } } }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=45, public"));

    // An explicit maxAge: 0 still wins over the default.
    let resp = with_default.execute(Request::new("{ plain zero }")).await;
    assert_eq!(cache_control_header(&resp), None);

    // allow_zero_max_age = true emits max-age=0 headers.
    let allow_zero = Server::builder()
        .sdl(sdl)
        .cache_control(CacheControlOptions::new().allow_zero_max_age(true))
        .query("plain", |_| Ok("ok"))
        .query("post", |_| Ok(Value::object([("id", Value::from("1"))])))
        .query("zero", |_| Ok("z"))
        .query("privateZero", |_| Ok("pz"))
        .build()
        .expect("valid server");

    let resp = allow_zero.execute(Request::new("{ zero }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=0, public"));

    let resp = allow_zero.execute(Request::new("{ privateZero }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=0, private"));
}

#[tokio::test]
async fn mutations_and_errors_never_emit_cache_control() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                post: Post @cacheControl(maxAge: 60)
                failing: String @cacheControl(maxAge: 60)
            }
            type Mutation {
                updatePost: Post @cacheControl(maxAge: 60)
            }
            type Post @cacheControl(maxAge: 60) {
                id: ID!
            }
            ",
        )
        .cache_control(
            CacheControlOptions::new()
                .allow_zero_max_age(true)
                .include_extension(true),
        )
        .query("post", |_| Ok(Value::object([("id", Value::from("1"))])))
        .query("failing", |_| Err::<String, _>(Error::new("boom")))
        .mutation("updatePost", |_| {
            Ok(Value::object([("id", Value::from("1"))]))
        })
        .build()
        .expect("valid server");

    // Mutation never emits Cache-Control nor extensions.cacheControl.
    let resp = server
        .execute(Request::new("mutation { updatePost { id } }"))
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);
    assert!(!resp.extensions.contains_key("cacheControl"));

    // Validation error never emits Cache-Control nor extensions.cacheControl.
    let resp = server.execute(Request::new("{ doesNotExist }")).await;
    assert!(!resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);
    assert!(!resp.extensions.contains_key("cacheControl"));

    // Field error: HTTP Cache-Control is omitted so errors aren't cached.
    let resp = server
        .execute(Request::new("{ post { id } failing }"))
        .await;
    assert!(!resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);
    // Extension hints are still present on executed queries when include_extension is true.
    assert!(resp.extensions.contains_key("cacheControl"));
}

#[tokio::test]
async fn extensions_cache_control_and_set_http_header_toggle() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                post: Post @cacheControl(maxAge: 60)
            }
            type Post {
                id: ID!
                votes: Int! @cacheControl(maxAge: 10, scope: PRIVATE)
            }
            ",
        )
        .cache_control(
            CacheControlOptions::new()
                .set_http_header(false)
                .include_extension(true),
        )
        .query("post", |_| {
            Ok(Value::object([
                ("id", Value::from("1")),
                ("votes", Value::Int(7)),
            ]))
        })
        .build()
        .expect("valid server");

    let resp = server.execute(Request::new("{ post { id votes } }")).await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);

    let cc = resp
        .extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .expect("extensions.cacheControl present");
    assert_eq!(cc.get("version"), Some(&Value::Int(1)));
    let hints = cc
        .get("hints")
        .and_then(Value::as_list)
        .expect("hints list");
    assert_eq!(hints.len(), 2, "{hints:?}");
    assert_eq!(
        hints[0].to_json_string(),
        r#"{"path":["post"],"maxAge":60}"#
    );
    assert_eq!(
        hints[1].to_json_string(),
        r#"{"path":["post","votes"],"maxAge":10,"scope":"PRIVATE"}"#
    );
}

#[tokio::test]
async fn typename_does_not_degrade_max_age() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                post: Post @cacheControl(maxAge: 60)
            }
            type Post {
                id: ID!
            }
            ",
        )
        .cache_control(CacheControlOptions::new())
        .query("post", |_| Ok(Value::object([("id", Value::from("1"))])))
        .build()
        .expect("valid server");

    let resp = server
        .execute(Request::new("{ __typename post { __typename id } }"))
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));
}

#[tokio::test]
async fn interface_and_union_concrete_type_inspection() {
    let server = Server::builder()
        .sdl(
            r"
            interface Node @cacheControl(maxAge: 30) {
                id: ID!
            }
            type Article implements Node @cacheControl(maxAge: 60) {
                id: ID!
                title: String!
            }
            type PrivateNote implements Node @cacheControl(maxAge: 10, scope: PRIVATE) {
                id: ID!
                secret: String!
            }
            type PlainNode implements Node {
                id: ID!
            }
            union SearchResult = Article | PrivateNote
            type Query {
                node(kind: String!): Node
                search: [SearchResult!]!
            }
            ",
        )
        .cache_control(CacheControlOptions::new())
        .query("node", |ctx| {
            let kind: String = ctx.arg("kind")?;
            Ok(match kind.as_str() {
                "article" => Value::object([
                    ("__typename", Value::from("Article")),
                    ("id", Value::from("1")),
                    ("title", Value::from("Hi")),
                ]),
                "note" => Value::object([
                    ("__typename", Value::from("PrivateNote")),
                    ("id", Value::from("2")),
                    ("secret", Value::from("shh")),
                ]),
                _ => Value::object([
                    ("__typename", Value::from("PlainNode")),
                    ("id", Value::from("3")),
                ]),
            })
        })
        .query("search", |_| {
            Ok(Value::List(vec![
                Value::object([
                    ("__typename", Value::from("Article")),
                    ("id", Value::from("1")),
                    ("title", Value::from("Hi")),
                ]),
                Value::object([
                    ("__typename", Value::from("PrivateNote")),
                    ("id", Value::from("2")),
                    ("secret", Value::from("shh")),
                ]),
            ]))
        })
        .build()
        .expect("valid server");

    // Concrete Article overrides interface Node (60 vs 30).
    let resp = server
        .execute(Request::new(
            r#"{ node(kind: "article") { id ... on Article { title } } }"#,
        ))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));

    // PlainNode has no directive -> falls back to interface Node's maxAge: 30.
    let resp = server
        .execute(Request::new(r#"{ node(kind: "plain") { id } }"#))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=30, public"));

    // Union list with Article (60, public) + PrivateNote (10, private) -> 10, private.
    let resp = server
        .execute(Request::new(
            "{ search { ... on Article { title } ... on PrivateNote { secret } } }",
        ))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=10, private"));
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn federated_entities_concrete_type_inspection() {
    let server = Server::builder()
        .sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@key"])

            type Product @key(fields: "id") @cacheControl(maxAge: 60) {
                id: ID!
                name: String!
                price: Int! @cacheControl(maxAge: 10)
                reviews: [Review!]! @cacheControl(inheritMaxAge: true)
            }

            type Review {
                body: String!
            }

            type User @key(fields: "id") @cacheControl(maxAge: 30, scope: PRIVATE) {
                id: ID!
                email: String!
            }

            type Ephemeral @key(fields: "id") {
                id: ID!
            }
            "#,
        )
        .cache_control(CacheControlOptions::new().include_extension(true))
        .entity("Product", |ectx, rep| {
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
            if id == "missing" {
                return Ok(Value::Null);
            }
            if id == "custom-hdr" {
                ectx.set_response_header("x-entity", "product");
            }
            Ok(Value::object([
                ("id", Value::from(id)),
                ("name", Value::from("Widget")),
                ("price", Value::Int(99)),
                (
                    "reviews",
                    Value::List(vec![Value::object([("body", Value::from("Great"))])]),
                ),
            ]))
        })
        .entity("User", |_ectx, rep| {
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
            Ok(Value::object([
                ("id", Value::from(id)),
                ("email", Value::from("u@example.com")),
            ]))
        })
        .entity("Ephemeral", |_ectx, rep| {
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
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

    // 1. Single Product entity -> max-age=60, public (plus entity response header!).
    let resp = run_entities(
        Value::List(vec![Value::object([
            ("__typename", Value::from("Product")),
            ("id", Value::from("custom-hdr")),
        ])]),
        "... on Product { id name reviews { body } }",
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));
    assert_eq!(resp.headers.get("x-entity"), Some("product"));

    // 2. Selecting Product.price (maxAge: 10) restricts to 10.
    let resp = run_entities(
        Value::List(vec![Value::object([
            ("__typename", Value::from("Product")),
            ("id", Value::from("1")),
        ])]),
        "... on Product { id price }",
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));

    // 3. Mixed Product (60, public) + User (30, private) -> max-age=30, private.
    let resp = run_entities(
        Value::List(vec![
            Value::object([
                ("__typename", Value::from("Product")),
                ("id", Value::from("1")),
            ]),
            Value::object([
                ("__typename", Value::from("User")),
                ("id", Value::from("2")),
            ]),
        ]),
        "... on Product { name } ... on User { email }",
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=30, private"));

    // Verify extensions.cacheControl hints record concrete entity paths.
    let hints = resp
        .extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .and_then(|o| o.get("hints"))
        .and_then(Value::as_list)
        .expect("hints list");
    assert_eq!(
        hints[0].to_json_string(),
        r#"{"path":["_entities",0],"maxAge":60}"#
    );
    assert_eq!(
        hints[1].to_json_string(),
        r#"{"path":["_entities",1],"maxAge":30,"scope":"PRIVATE"}"#
    );

    // 4. Product (60) + Ephemeral (no @cacheControl -> 0) -> uncacheable (omitted).
    let resp = run_entities(
        Value::List(vec![
            Value::object([
                ("__typename", Value::from("Product")),
                ("id", Value::from("1")),
            ]),
            Value::object([
                ("__typename", Value::from("Ephemeral")),
                ("id", Value::from("9")),
            ]),
        ]),
        "... on Product { name } ... on Ephemeral { id }",
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), None);

    // 5. Missing (null) Product entity falls back to representation's __typename ("Product" -> 60).
    let resp = run_entities(
        Value::List(vec![Value::object([
            ("__typename", Value::from("Product")),
            ("id", Value::from("missing")),
        ])]),
        "... on Product { name }",
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));

    // 6. Empty representations list falls back to default_max_age (0 -> omitted).
    let resp = run_entities(Value::List(vec![]), "... on Product { name }").await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), None);
}

#[tokio::test]
async fn resolver_explicit_cache_control_header_is_not_overwritten() {
    let server = Server::builder()
        .sdl("type Query { item(noStore: Boolean!): String! @cacheControl(maxAge: 60) }")
        .cache_control(CacheControlOptions::new())
        .query("item", |ctx| {
            let no_store: bool = ctx.arg("noStore")?;
            if no_store {
                ctx.set_response_header("cache-control", "no-store");
            }
            Ok("ok")
        })
        .build()
        .expect("valid server");

    let resp = server
        .execute(Request::new("{ item(noStore: false) }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));

    let resp = server
        .execute(Request::new("{ item(noStore: true) }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("no-store"));
}

#[tokio::test]
async fn type_max_age_beats_field_inherit_and_type_inherit_max_age() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                post: Post @cacheControl(maxAge: 60)
            }
            type Post {
                id: ID!
                author: Author @cacheControl(inheritMaxAge: true)
                inheritingAuthor: Author @cacheControl(inheritMaxAge: true, maxAge: 5)
                meta: Meta
                plainAuthor: Author @cacheControl(maxAge: 30)
            }
            type Author @cacheControl(maxAge: 10) {
                name: String!
            }
            type Meta @cacheControl(inheritMaxAge: true) {
                tag: String!
            }
            ",
        )
        .cache_control(CacheControlOptions::new())
        .query("post", |_| {
            let author = Value::object([("name", Value::from("Ada"))]);
            Ok(Value::object([
                ("id", Value::from("1")),
                ("author", author.clone()),
                ("inheritingAuthor", author.clone()),
                ("plainAuthor", author),
                ("meta", Value::object([("tag", Value::from("t"))])),
            ]))
        })
        .build()
        .expect("valid server");

    // A field's inheritMaxAge yields to its return type's maxAge (Apollo).
    let resp = server
        .execute(Request::new("{ post { author { name } } }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));

    // maxAge alongside inheritMaxAge is ignored; the type's maxAge applies.
    let resp = server
        .execute(Request::new("{ post { inheritingAuthor { name } } }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));

    // A field's own maxAge overrides the type's.
    let resp = server
        .execute(Request::new("{ post { plainAuthor { name } } }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=30, public"));

    // A type-level inheritMaxAge makes unannotated fields returning it inherit.
    let resp = server
        .execute(Request::new("{ post { meta { tag } } }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));
}

#[tokio::test]
async fn resolver_cache_control_header_in_plugin_form_is_merged() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                item(hdr: String!): String! @cacheControl(maxAge: 60)
                uncached(hdr: String!): String!
            }
            ",
        )
        .cache_control(CacheControlOptions::new())
        .query("item", |ctx| {
            let hdr: String = ctx.arg("hdr")?;
            ctx.set_response_header("cache-control", hdr);
            Ok("ok")
        })
        .query("uncached", |ctx| {
            let hdr: String = ctx.arg("hdr")?;
            ctx.set_response_header("cache-control", hdr);
            Ok("ok")
        })
        .build()
        .expect("valid server");

    let run = |hdr: &str| server.execute(Request::new(format!(r#"{{ item(hdr: "{hdr}") }}"#)));
    // A stricter resolver policy wins.
    let resp = run("max-age=30, private").await;
    assert_eq!(cache_control_header(&resp), Some("max-age=30, private"));
    // A looser resolver policy is restricted to the computed one.
    let resp = run("max-age=120, public").await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));
    // Merging down to 0 clears a stale plugin-form header when allow_zero_max_age is false.
    let resp = server
        .execute(Request::new(r#"{ uncached(hdr: "max-age=120, public") }"#))
        .await;
    assert_eq!(cache_control_header(&resp), None);
    let resp = run("max-age=0, private").await;
    assert_eq!(cache_control_header(&resp), None);
    // Any other form is left alone.
    let resp = run("public, max-age=120").await;
    assert_eq!(cache_control_header(&resp), Some("public, max-age=120"));
}

#[tokio::test]
async fn document_cache_skips_validation_with_cache_control_installed() {
    struct ValidateCounter(AtomicUsize);
    impl Instrumentation for ValidateCounter {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::VALIDATE
        }
        fn validation_cacheability(&self) -> ValidationCacheability {
            ValidationCacheability::DocumentOnly
        }
        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: artemis_core::NextValidate<'a>,
        ) -> ValidateResult {
            self.0.fetch_add(1, Ordering::SeqCst);
            next.run(ctx)
        }
    }

    let cache = Arc::new(DocumentCache::new());
    let counter = Arc::new(ValidateCounter(AtomicUsize::new(0)));
    let cc = Arc::new(CacheControlInstrumentation::new());
    assert_eq!(
        cc.validation_cacheability(),
        ValidationCacheability::DocumentOnly
    );

    let schema = SchemaBuilder::new()
        .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .add_sdl("type Query { hello: String! @cacheControl(maxAge: 30) }")
        .sync_resolver("Query", "hello", |_| Ok(Value::from("world")))
        .build()
        .expect("valid schema");

    for _ in 0..3 {
        let req = ExecutionRequest::new("{ hello }")
            .instrumentation(Arc::clone(&cache) as Arc<dyn Instrumentation>)
            .instrumentation(Arc::clone(&counter) as Arc<dyn Instrumentation>)
            .instrumentation(Arc::clone(&cc) as Arc<dyn Instrumentation>);
        let resp = execute(&schema, req).await;
        assert!(resp.is_ok());
        assert_eq!(
            resp.headers.get("cache-control"),
            Some("max-age=30, public")
        );
    }

    // DocumentCache cached the validated AST on the first request; subsequent
    // requests skipped validation completely.
    assert_eq!(counter.0.load(Ordering::SeqCst), 1);
    assert_eq!(cache.stats().hits, 2);
}

#[test]
fn cache_policy_formatting() {
    assert_eq!(
        CachePolicy {
            max_age: 60,
            scope: CacheControlScope::Public
        }
        .to_header_value(),
        "max-age=60, public"
    );
    assert_eq!(
        CachePolicy {
            max_age: 0,
            scope: CacheControlScope::Private
        }
        .to_header_value(),
        "max-age=0, private"
    );
}

#[tokio::test]
async fn schema_declaring_only_scope_enum_gets_directive() {
    let server = Server::builder()
        .sdl(
            r"
            enum CacheControlScope { PUBLIC PRIVATE }
            type Query { hello: String! @cacheControl(maxAge: 30, scope: PRIVATE) }
            ",
        )
        .cache_control(CacheControlOptions::new())
        .query("hello", |_| Ok("world"))
        .build()
        .expect("valid server");
    let resp = server.execute(Request::new("{ hello }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=30, private"));
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn dynamic_cache_hint_overrides_static_max_age_and_scope() {
    async fn resolve_async_item(ctx: &Ctx<'_>) -> Result<&'static str, Error> {
        tokio::task::yield_now().await;
        let mode: String = ctx.arg("mode")?;
        match mode.as_str() {
            "lower" => ctx.set_cache_hint(CacheHint::new().max_age(10)),
            "private" => ctx.set_cache_hint(CacheHint::new().scope(CacheControlScope::Private)),
            "both" => {
                // Repeated calls on the same field path merge per provided component.
                ctx.set_cache_hint(CacheHint::new().max_age(25));
                ctx.set_cache_hint(CacheHint::private());
                // Empty hint is a no-op.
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
                publicItem(personalized: Boolean!): String! @cacheControl(maxAge: 60, scope: PUBLIC)
                privateItem(makePublic: Boolean!): String! @cacheControl(maxAge: 60, scope: PRIVATE)
                unannotatedRoot(cacheable: Boolean!): String!
                asyncItem(mode: String!): String! @cacheControl(maxAge: 60, scope: PUBLIC)
            }
            ",
        )
        .cache_control(CacheControlOptions::new())
        .query("item", |ctx| {
            if ctx.arg::<bool>("lowStock")? {
                ctx.set_cache_hint(CacheHint::new().max_age(10));
            }
            Ok("sku-1")
        })
        .query("publicItem", |ctx| {
            if ctx.arg::<bool>("personalized")? {
                ctx.set_cache_hint(CacheHint::new().scope(CacheControlScope::Private));
            }
            Ok("pub")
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

    // 1. Static @cacheControl(maxAge: 60) overridden to max_age(10) -> max-age=10, public.
    let resp = server
        .execute(Request::new("{ item(lowStock: true) }"))
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));

    let resp = server
        .execute(Request::new("{ item(lowStock: false) }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));

    // 2. Static @cacheControl(maxAge: 60, scope: PUBLIC) overridden to Private -> max-age=60, private.
    let resp = server
        .execute(Request::new("{ publicItem(personalized: true) }"))
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), Some("max-age=60, private"));

    // 3. Static PRIVATE overridden dynamically to PUBLIC -> max-age=60, public (Apollo semantics).
    let resp = server
        .execute(Request::new("{ privateItem(makePublic: true) }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));

    // 4. Unannotated root field (default_max_age = 0) dynamically opting into max_age(45).
    let resp = server
        .execute(Request::new("{ unannotatedRoot(cacheable: true) }"))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=45, public"));
    let resp = server
        .execute(Request::new("{ unannotatedRoot(cacheable: false) }"))
        .await;
    assert_eq!(cache_control_header(&resp), None);

    // 5. Async resolver (`OwnedResolveContext`) calling set_cache_hint after `.await`.
    let resp = server
        .execute(Request::new(r#"{ asyncItem(mode: "lower") }"#))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));

    let resp = server
        .execute(Request::new(r#"{ asyncItem(mode: "private") }"#))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, private"));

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
async fn dynamic_cache_hint_on_unannotated_custom_leaf_scalar_fast_path() {
    let sdl = r"
        type Query {
            post: Post @cacheControl(maxAge: 60)
        }
        type Post {
            id: ID!
            liveBadge(suppress: Boolean!, makePrivate: Boolean!): String!
        }
    ";

    let build = |allow_zero: bool| {
        Server::builder()
            .sdl(sdl)
            .cache_control(
                CacheControlOptions::new()
                    .allow_zero_max_age(allow_zero)
                    .include_extension(true),
            )
            .query("post", |_| Ok(Value::object([("id", Value::from("1"))])))
            .resolver("Post", "liveBadge", |ctx| {
                if ctx.arg::<bool>("suppress")? {
                    ctx.set_cache_hint(CacheHint::new().max_age(0));
                }
                if ctx.arg::<bool>("makePrivate")? {
                    ctx.set_cache_hint(CacheHint::private());
                }
                Ok("LIVE")
            })
            .build()
            .expect("valid server")
    };

    // allow_zero_max_age == false -> header omitted when unannotated leaf calls max_age(0).
    let server_omit = build(false);
    let resp = server_omit
        .execute(Request::new(
            "{ post { id liveBadge(suppress: true, makePrivate: false) } }",
        ))
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);

    // Leaf setting only scope(Private) preserves parent's maxAge=60 and flips scope to private.
    let resp = server_omit
        .execute(Request::new(
            "{ post { id liveBadge(suppress: false, makePrivate: true) } }",
        ))
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), Some("max-age=60, private"));

    // allow_zero_max_age == true -> emits max-age=0, public AND includes leaf hint in extensions.
    let server_allow_zero = build(true);
    let resp = server_allow_zero
        .execute(Request::new(
            "{ post { id liveBadge(suppress: true, makePrivate: false) } }",
        ))
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), Some("max-age=0, public"));

    let hints = resp
        .extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .and_then(|o| o.get("hints"))
        .and_then(Value::as_list)
        .expect("extensions.cacheControl.hints present");
    assert_eq!(hints.len(), 2, "{hints:?}");
    assert_eq!(
        hints[0].to_json_string(),
        r#"{"path":["post"],"maxAge":60}"#
    );
    assert_eq!(
        hints[1].to_json_string(),
        r#"{"path":["post","liveBadge"],"maxAge":0}"#
    );
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn dynamic_cache_hint_entity_resolver_and_extensions() {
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
                "flash" => ectx.set_cache_hint(CacheHint::new().max_age(10)),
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

    // 1. Entity resolver lowers maxAge from 60 to 10.
    let resp = run_entities(
        Value::List(vec![Value::object([
            ("__typename", Value::from("Product")),
            ("id", Value::from("flash")),
        ])]),
        "... on Product { id name }",
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));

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

    // 2. Entity resolver flips scope to PRIVATE while preserving static maxAge: 60.
    let resp = run_entities(
        Value::List(vec![Value::object([
            ("__typename", Value::from("Product")),
            ("id", Value::from("personal")),
        ])]),
        "... on Product { id name }",
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), Some("max-age=60, private"));

    // 3. Entity resolver calls no_cache() -> omits Cache-Control header.
    let resp = run_entities(
        Value::List(vec![Value::object([
            ("__typename", Value::from("Product")),
            ("id", Value::from("uncacheable")),
        ])]),
        "... on Product { id }",
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);

    // 4. Multiple representations in one batch: stricter hint (10) is never relaxed by later (60).
    let resp = run_entities(
        Value::List(vec![
            Value::object([
                ("__typename", Value::from("Product")),
                ("id", Value::from("flash")),
            ]),
            Value::object([
                ("__typename", Value::from("Product")),
                ("id", Value::from("relaxed")),
            ]),
        ]),
        "... on Product { id }",
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));

    // 5. Unannotated entity dynamically opting into max_age(30).
    let resp = run_entities(
        Value::List(vec![Value::object([
            ("__typename", Value::from("UnannotatedEntity")),
            ("id", Value::from("dynamic")),
        ])]),
        "... on UnannotatedEntity { id }",
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), Some("max-age=30, public"));
}

#[tokio::test]
async fn dynamic_cache_hint_extensions_reflects_overrides_without_duplicates() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                post: Post @cacheControl(maxAge: 60, scope: PUBLIC)
            }
            type Post {
                id: ID!
                price: Int!
                staticChild: String! @cacheControl(maxAge: 30)
            }
            ",
        )
        .cache_control(CacheControlOptions::new().include_extension(true))
        .query("post", |ctx| {
            ctx.set_cache_hint(
                CacheHint::new()
                    .max_age(20)
                    .scope(CacheControlScope::Private),
            );
            Ok(Value::object([
                ("id", Value::from("1")),
                ("staticChild", Value::from("hi")),
            ]))
        })
        .resolver("Post", "price", |ctx| {
            ctx.set_cache_hint(CacheHint::max_age_only(5));
            Ok(99)
        })
        .build()
        .expect("valid server");

    let resp = server
        .execute(Request::new("{ post { id price staticChild } }"))
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), Some("max-age=5, private"));

    let cc = resp
        .extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .expect("extensions.cacheControl present");
    assert_eq!(cc.get("version"), Some(&Value::Int(1)));
    let hints = cc
        .get("hints")
        .and_then(Value::as_list)
        .expect("hints list");
    assert_eq!(hints.len(), 3, "{hints:?}");
    assert_eq!(
        hints[0].to_json_string(),
        r#"{"path":["post"],"maxAge":20,"scope":"PRIVATE"}"#
    );
    assert_eq!(
        hints[1].to_json_string(),
        r#"{"path":["post","staticChild"],"maxAge":30}"#
    );
    assert_eq!(
        hints[2].to_json_string(),
        r#"{"path":["post","price"],"maxAge":5}"#
    );
}

#[tokio::test]
async fn dynamic_cache_hint_is_noop_without_instrumentation() {
    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@key"])

            type Query {
                hello: String!
            }

            type Product @key(fields: "id") {
                id: ID!
            }
            "#,
        )
        .query("hello", |ctx| {
            ctx.set_cache_hint(
                CacheHint::new()
                    .max_age(60)
                    .scope(CacheControlScope::Private),
            );
            Ok("world")
        })
        .entity("Product", |ectx, rep| {
            ectx.set_cache_hint(CacheHint::new().max_age(30));
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
            Ok(Value::object([("id", Value::from(id))]))
        })
        .build()
        .expect("valid server");

    let resp = server.execute(Request::new("{ hello }")).await;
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
    let resp = server
        .execute(
            Request::new(
                "query($reps: [_Any!]!) { _entities(representations: $reps) { ... on Product { id } } }",
            )
            .variables(vars),
        )
        .await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);
    assert!(!resp.extensions.contains_key("cacheControl"));
}

#[tokio::test]
async fn mutations_and_subscriptions_ignore_dynamic_cache_hints() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                ping: String! @cacheControl(maxAge: 60)
            }
            type Mutation {
                doWork: String! @cacheControl(maxAge: 60)
            }
            type Subscription {
                ticks: Int! @cacheControl(maxAge: 60)
            }
            ",
        )
        .cache_control(
            CacheControlOptions::new()
                .allow_zero_max_age(true)
                .include_extension(true),
        )
        .query("ping", |_| Ok("pong"))
        .mutation("doWork", |ctx| {
            ctx.set_cache_hint(
                CacheHint::new()
                    .max_age(30)
                    .scope(CacheControlScope::Public),
            );
            Ok("done")
        })
        .subscription("ticks", |ctx| {
            ctx.set_cache_hint(CacheHint::max_age_only(30));
            Ok(stream::iter([1_i64, 2]))
        })
        .subscription_event("ticks", |ctx| {
            ctx.set_cache_hint(
                CacheHint::new()
                    .max_age(15)
                    .scope(CacheControlScope::Private),
            );
            Ok(ctx.parent_value().clone())
        })
        .build()
        .expect("valid server");

    // Mutation ignores dynamic hints and emits neither header nor extension.
    let resp = server.execute(Request::new("mutation { doWork }")).await;
    assert!(resp.is_ok());
    assert_eq!(cache_control_header(&resp), None);
    assert!(!resp.extensions.contains_key("cacheControl"));

    // Subscription ignores dynamic hints on every emitted event.
    let mut sub = server
        .subscribe(Request::new("subscription { ticks }"))
        .await
        .expect("subscription stream");
    let mut count = 0;
    while let Some(ev) = sub.next().await {
        count += 1;
        assert!(ev.is_ok());
        assert_eq!(cache_control_header(&ev), None);
        assert!(!ev.extensions.contains_key("cacheControl"));
    }
    assert_eq!(count, 2);
}

fn cache_control_hints(resp: &artemis_server::Response) -> Vec<String> {
    resp.extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .and_then(|o| o.get("hints"))
        .and_then(Value::as_list)
        .expect("extensions.cacheControl.hints present")
        .iter()
        .map(Value::to_json_string)
        .collect()
}

#[tokio::test]
async fn dynamic_cache_hint_on_abstract_list_field_overrides_every_item() {
    let server = Server::builder()
        .sdl(
            r"
            interface Node { id: ID! }
            type Article implements Node @cacheControl(maxAge: 30) { id: ID! }
            type Video implements Node @cacheControl(maxAge: 45, scope: PUBLIC) { id: ID! }
            type Query {
                nodes(mode: String!): [Node!]!
            }
            ",
        )
        .cache_control(CacheControlOptions::new().include_extension(true))
        .query("nodes", |ctx| {
            match ctx.arg::<String>("mode")?.as_str() {
                // Raise every item past its concrete type's static maxAge.
                "raise" => ctx.set_cache_hint(CacheHint::max_age_only(120)),
                "private" => ctx.set_cache_hint(CacheHint::private()),
                _ => {}
            }
            Ok(Value::List(vec![
                Value::object([
                    ("__typename", Value::from("Article")),
                    ("id", Value::from("a")),
                ]),
                Value::object([
                    ("__typename", Value::from("Video")),
                    ("id", Value::from("v")),
                ]),
            ]))
        })
        .build()
        .expect("valid server");

    // Static per-item policies: min(30, 45).
    let resp = server
        .execute(Request::new(r#"{ nodes(mode: "none") { id } }"#))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=30, public"));

    // The list field's own hint replaces every item's maxAge (Apollo
    // `setCacheHint` replace semantics), and is not double-counted as a
    // separate field-level hint.
    let resp = server
        .execute(Request::new(r#"{ nodes(mode: "raise") { id } }"#))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=120, public"));
    assert_eq!(
        cache_control_hints(&resp),
        [
            r#"{"path":["nodes",0],"maxAge":120}"#,
            r#"{"path":["nodes",1],"maxAge":120,"scope":"PUBLIC"}"#,
        ]
    );

    // A scope-only hint keeps each item's static maxAge.
    let resp = server
        .execute(Request::new(r#"{ nodes(mode: "private") { id } }"#))
        .await;
    assert_eq!(cache_control_header(&resp), Some("max-age=30, private"));
    assert_eq!(
        cache_control_hints(&resp),
        [
            r#"{"path":["nodes",0],"maxAge":30,"scope":"PRIVATE"}"#,
            r#"{"path":["nodes",1],"maxAge":45,"scope":"PRIVATE"}"#,
        ]
    );
}

#[tokio::test]
async fn dynamic_cache_hint_raising_parent_keeps_child_static_restrictions() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                post: Post @cacheControl(maxAge: 10)
            }
            type Post {
                id: ID!
                title: String! @cacheControl(maxAge: 60)
            }
            ",
        )
        .cache_control(CacheControlOptions::new().include_extension(true))
        .query("post", |ctx| {
            ctx.set_cache_hint(CacheHint::max_age_only(300));
            Ok(Value::object([
                ("id", Value::from("1")),
                ("title", Value::from("t")),
            ]))
        })
        .build()
        .expect("valid server");

    // Without the child, the raised parent hint governs.
    let resp = server.execute(Request::new("{ post { id } }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=300, public"));
    assert_eq!(
        cache_control_hints(&resp),
        [r#"{"path":["post"],"maxAge":300}"#]
    );

    // A child's static hint still restricts the overall policy.
    let resp = server.execute(Request::new("{ post { id title } }")).await;
    assert_eq!(cache_control_header(&resp), Some("max-age=60, public"));
    assert_eq!(
        cache_control_hints(&resp),
        [
            r#"{"path":["post"],"maxAge":300}"#,
            r#"{"path":["post","title"],"maxAge":60}"#,
        ]
    );
}

#[tokio::test]
async fn dynamic_cache_hints_inside_list_items_keep_per_index_paths() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                posts: [Post!]! @cacheControl(maxAge: 60)
            }
            type Post {
                id: ID!
                price: Int!
                badge: String! @cacheControl(maxAge: 50)
            }
            ",
        )
        .cache_control(CacheControlOptions::new().include_extension(true))
        .query("posts", |_| {
            Ok(Value::List(
                ["1", "2", "3"]
                    .into_iter()
                    .map(|id| Value::object([("id", Value::from(id))]))
                    .collect(),
            ))
        })
        .resolver("Post", "price", |ctx| {
            match ctx
                .parent_value()
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_str)
            {
                Some("1") => ctx.set_cache_hint(CacheHint::max_age_only(30)),
                Some("2") => ctx.set_cache_hint(CacheHint::private()),
                _ => {}
            }
            Ok(9)
        })
        .resolver("Post", "badge", |ctx| {
            // Annotated custom-resolved field: override only on item "3".
            if ctx
                .parent_value()
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_str)
                == Some("3")
            {
                ctx.set_cache_hint(CacheHint::max_age_only(5));
            }
            Ok("b")
        })
        .build()
        .expect("valid server");

    let resp = server
        .execute(Request::new("{ posts { id price badge } }"))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=5, private"));
    assert_eq!(
        cache_control_hints(&resp),
        [
            r#"{"path":["posts"],"maxAge":60}"#,
            r#"{"path":["posts",0,"badge"],"maxAge":50}"#,
            r#"{"path":["posts",1,"badge"],"maxAge":50}"#,
            r#"{"path":["posts",2,"badge"],"maxAge":5}"#,
            r#"{"path":["posts",0,"price"],"maxAge":30}"#,
            r#"{"path":["posts",1,"price"],"scope":"PRIVATE"}"#,
        ]
    );
}

#[tokio::test]
async fn concurrent_async_sibling_resolvers_setting_hints_aggregate() {
    async fn first(ctx: &Ctx<'_>) -> Result<&'static str, Error> {
        ctx.set_cache_hint(CacheHint::max_age_only(50));
        tokio::task::yield_now().await;
        ctx.set_cache_hint(CacheHint::max_age_only(20));
        tokio::task::yield_now().await;
        Ok("a")
    }
    async fn second(ctx: &Ctx<'_>) -> Result<&'static str, Error> {
        tokio::task::yield_now().await;
        ctx.set_cache_hint(CacheHint::private());
        tokio::task::yield_now().await;
        ctx.set_cache_hint(CacheHint::max_age_only(40));
        Ok("b")
    }
    async fn score(ctx: &Ctx<'_>) -> Result<i64, Error> {
        let n = ctx
            .parent_value()
            .as_object()
            .and_then(|o| o.get("n"))
            .and_then(Value::as_i64)
            .unwrap_or_default();
        for _ in 0..n % 3 {
            tokio::task::yield_now().await;
        }
        ctx.set_cache_hint(CacheHint::max_age_only(u64::try_from(n).unwrap_or(0) + 25));
        Ok(n)
    }

    let server = Server::builder()
        .sdl(
            r"
            type Query {
                first: String! @cacheControl(maxAge: 100)
                second: String! @cacheControl(maxAge: 100, scope: PUBLIC)
                items: [Item!]! @cacheControl(maxAge: 100)
            }
            type Item { n: Int! score: Int! }
            ",
        )
        .cache_control(CacheControlOptions::new())
        .query_async_fn("first", first)
        .query_async_fn("second", second)
        .query("items", |_| {
            Ok(Value::List(
                (0..32_i64)
                    .rev()
                    .map(|n| Value::object([("n", Value::Int(n))]))
                    .collect(),
            ))
        })
        .resolver_async_fn("Item", "score", score)
        .build()
        .expect("valid server");

    // Sibling root fields interleave across `.await`s; each field's final hint
    // replaces its own static policy (first -> 20, second -> 40 + PRIVATE).
    let resp = server.execute(Request::new("{ first second }")).await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=20, private"));

    // 32 concurrent list-item leaf resolvers: overall maxAge is the minimum.
    let resp = server.execute(Request::new("{ items { n score } }")).await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=25, public"));
}

#[tokio::test]
async fn dynamic_entity_hints_with_mixed_types_and_aliased_batches() {
    let server = Server::builder()
        .sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.0", import: ["@key"])

            type Product @key(fields: "id") @cacheControl(maxAge: 60, scope: PUBLIC) {
                id: ID!
            }

            type Review @key(fields: "id") {
                id: ID!
            }
            "#,
        )
        .cache_control(CacheControlOptions::new().include_extension(true))
        .entity("Product", |ectx, rep| {
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
            if id == "flash" {
                ectx.set_cache_hint(CacheHint::max_age_only(10));
            }
            Ok(Value::object([("id", Value::from(id))]))
        })
        .entity("Review", |ectx, rep| {
            let id = rep.get("id").and_then(Value::as_str).unwrap_or_default();
            ectx.set_cache_hint(CacheHint::max_age_only(30));
            Ok(Value::object([("id", Value::from(id))]))
        })
        .build()
        .expect("valid federated server");

    let representation = |ty: &str, id: &str| {
        Value::object([("__typename", Value::from(ty)), ("id", Value::from(id))])
    };

    // Mixed types in one `_entities` call: the Product batch's hint applies to
    // every Product item (0 and 2), the Review batch's only to item 1.
    let mut vars = OrderedMap::new();
    vars.insert(
        "reps".to_owned(),
        Value::List(vec![
            representation("Product", "flash"),
            representation("Review", "r1"),
            representation("Product", "plain"),
        ]),
    );
    let resp = server
        .execute(
            Request::new(
                "query($reps: [_Any!]!) { _entities(representations: $reps) { ... on Product { id } ... on Review { id } } }",
            )
            .variables(vars),
        )
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));
    assert_eq!(
        cache_control_hints(&resp),
        [
            r#"{"path":["_entities",0],"maxAge":10,"scope":"PUBLIC"}"#,
            r#"{"path":["_entities",1],"maxAge":30}"#,
            r#"{"path":["_entities",2],"maxAge":10,"scope":"PUBLIC"}"#,
        ]
    );

    // Two aliased `_entities` selections are separate batches keyed by
    // response name: `b`'s Products keep their static policy.
    let mut vars = OrderedMap::new();
    vars.insert(
        "ra".to_owned(),
        Value::List(vec![representation("Product", "flash")]),
    );
    vars.insert(
        "rb".to_owned(),
        Value::List(vec![representation("Product", "plain")]),
    );
    let resp = server
        .execute(
            Request::new(
                "query($ra: [_Any!]!, $rb: [_Any!]!) { a: _entities(representations: $ra) { ... on Product { id } } b: _entities(representations: $rb) { ... on Product { id } } }",
            )
            .variables(vars),
        )
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(cache_control_header(&resp), Some("max-age=10, public"));
    assert_eq!(
        cache_control_hints(&resp),
        [
            r#"{"path":["a",0],"maxAge":10,"scope":"PUBLIC"}"#,
            r#"{"path":["b",0],"maxAge":60,"scope":"PUBLIC"}"#,
        ]
    );
}
