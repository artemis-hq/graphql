//! Request context and dependency injection: application data, request
//! data, typed arguments, parent access, request extensions.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::common::{data, run, v};
use artemis_server::{
    ContextData, Ctx, OrderedMap, Request, SelectedField, SelectionSetLookahead, Server, Value,
    codes,
};

struct Db {
    greeting: &'static str,
    calls: AtomicUsize,
}

#[derive(Debug, PartialEq)]
struct CurrentUser(String);

struct Locale(&'static str);

const SDL: &str = r"
    type Query {
        greet(name: String!, times: Int = 1, tags: [String!]): String!
        whoami: String
        locale: String!
        missing: String
        traceId: String
        viewer: Viewer!
        slow(n: Int!): Int!
    }
    type Viewer { name: String! shout: String! }
";

fn server() -> Server {
    server_with(Arc::new(Db {
        greeting: "Hello",
        calls: AtomicUsize::new(0),
    }))
}

fn server_with(db: Arc<Db>) -> Server {
    Server::builder()
        .sdl(SDL)
        .app_data_arc(db)
        .app_data(Locale("en"))
        .query("greet", |ctx| {
            let db = ctx.data::<Db>()?;
            db.calls.fetch_add(1, Ordering::SeqCst);
            let name: String = ctx.arg("name")?;
            let times: i64 = ctx.arg("times")?;
            let tags: Option<Vec<String>> = ctx.arg("tags")?;
            let mut out = vec![format!("{}, {name}", db.greeting); usize::try_from(times)?];
            if let Some(tags) = tags {
                out.push(tags.join("+"));
            }
            Ok(out.join(" "))
        })
        .query("whoami", |ctx| {
            Ok(ctx.data_opt::<CurrentUser>().map(|u| u.0.clone()))
        })
        .query("locale", |ctx| Ok(ctx.data::<Locale>()?.0))
        .query("missing", |ctx| Ok(ctx.data::<CurrentUser>()?.0.clone()))
        .query("traceId", |ctx| {
            Ok(ctx
                .request_extensions()
                .and_then(|e| e.get("traceId"))
                .cloned()
                .unwrap_or(Value::Null))
        })
        .query("viewer", |ctx| {
            let user = ctx.data::<CurrentUser>()?;
            Ok(Value::object([("name", Value::from(user.0.as_str()))]))
        })
        .resolver("Viewer", "shout", |ctx| {
            Ok(ctx.parent_field::<String>("name")?.to_uppercase())
        })
        .query("slow", |ctx| {
            let db = ctx.data_arc::<Db>()?;
            let n = ctx.arg::<i64>("n")?;
            Ok(async move { Ok(n * i64::try_from(db.greeting.len())?) })
        })
        .build()
        .expect("builds")
}

#[test]
fn application_data_and_typed_arguments() {
    let server = server();
    assert_eq!(
        data(
            &server,
            Request::new(r#"{ greet(name: "Ada", times: 2, tags: ["a", "b"]) }"#)
        ),
        r#"{"greet":"Hello, Ada Hello, Ada a+b"}"#
    );
    // Defaults are applied; an absent nullable argument is `None`.
    assert_eq!(
        data(&server, Request::new(r#"{ greet(name: "Bo") }"#)),
        r#"{"greet":"Hello, Bo"}"#
    );
    // Variables reach typed arguments too.
    assert_eq!(
        data(
            &server,
            Request::new("query($n: String!) { greet(name: $n) }").variable("n", "Cy")
        ),
        r#"{"greet":"Hello, Cy"}"#
    );
    assert_eq!(
        data(&server, Request::new("{ slow(n: 3) }")),
        r#"{"slow":15}"#
    );
}

#[test]
fn request_data_is_per_request_and_shadows_application_data() {
    let server = server();
    assert_eq!(
        data(&server, Request::new("{ whoami }")),
        r#"{"whoami":null}"#
    );
    assert_eq!(
        data(
            &server,
            Request::new("{ whoami viewer { name shout } }").data(CurrentUser("ada".into()))
        ),
        r#"{"whoami":"ada","viewer":{"name":"ada","shout":"ADA"}}"#
    );
    assert_eq!(
        data(&server, Request::new("{ locale }")),
        r#"{"locale":"en"}"#
    );
    assert_eq!(
        data(&server, Request::new("{ locale }").data(Locale("fr"))),
        r#"{"locale":"fr"}"#
    );
    // Shared `Arc` request data works too.
    assert_eq!(
        data(
            &server,
            Request::new("{ whoami }").data_arc(Arc::new(CurrentUser("bo".into())))
        ),
        r#"{"whoami":"bo"}"#
    );
}

#[test]
fn missing_context_values_are_internal_errors() {
    let response = run(&server(), Request::new("{ missing }"));
    assert_eq!(
        response.to_json_string(),
        concat!(
            r#"{"errors":[{"message":"Internal server error","locations":[{"line":1,"column":3}],"#,
            r#""path":["missing"],"extensions":{"code":"INTERNAL_SERVER_ERROR"}}],"data":{"missing":null}}"#
        )
    );

    // With internal errors exposed, the message names the missing type.
    let dev = Server::builder()
        .sdl("type Query { me: String }")
        .expose_internal_errors(true)
        .query("me", |ctx| Ok(ctx.data::<CurrentUser>()?.0.clone()))
        .build()
        .unwrap();
    let response = run(&dev, Request::new("{ me }"));
    assert!(
        response.errors[0].message.contains("CurrentUser"),
        "{:?}",
        response.errors
    );
}

#[test]
fn argument_type_mismatches_are_bad_user_input() {
    let server = Server::builder()
        .sdl("type Query { f(x: Int!): Int }")
        .query("f", |ctx| Ok(ctx.arg::<String>("x")?.len()))
        .build()
        .unwrap();
    let response = run(&server, Request::new("{ f(x: 3) }"));
    assert_eq!(
        response.errors[0].message,
        "argument \"x\": expected String, found Int"
    );
    assert_eq!(
        response.errors[0].extensions.get("code"),
        Some(&Value::from(codes::BAD_USER_INPUT))
    );
}

#[test]
fn request_extensions_are_visible() {
    let mut extensions = OrderedMap::new();
    extensions.insert("traceId".to_owned(), v(r#""abc-123""#));
    assert_eq!(
        data(
            &server(),
            Request::new("{ traceId }").extensions(extensions)
        ),
        r#"{"traceId":"abc-123"}"#
    );
}

#[test]
fn application_data_is_shared_across_requests() {
    let db = Arc::new(Db {
        greeting: "Hi",
        calls: AtomicUsize::new(0),
    });
    let server = server_with(Arc::clone(&db));
    for name in ["a", "b", "c"] {
        assert_eq!(
            data(
                &server,
                Request::new(format!(r#"{{ greet(name: "{name}") }}"#))
            ),
            format!(r#"{{"greet":"Hi, {name}"}}"#)
        );
    }
    assert_eq!(db.calls.load(Ordering::SeqCst), 3);
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    const fn assert_static<T: 'static>() {}
    fn assert_execute_future_is_send(server: &Server, req: Request) {
        fn assert_send<T: Send>(_: &T) {}
        let fut = server.execute(req);
        assert_send(&fut);
    }
    assert_send_sync::<Server>();
    assert_send_sync::<ContextData>();
    assert_static::<ContextData>();
    let _ = assert_execute_future_is_send;
};

#[test]
fn concurrent_requests_see_their_own_data() {
    let server = server();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .unwrap();
    let results = rt.block_on(async {
        let handles: Vec<_> = (0..32)
            .map(|i| {
                let server = server.clone();
                tokio::spawn(async move {
                    server
                        .execute(
                            Request::new("{ whoami viewer { shout } }")
                                .data(CurrentUser(format!("user{i}"))),
                        )
                        .await
                })
            })
            .collect();
        let mut out = Vec::new();
        for h in handles {
            out.push(h.await.unwrap());
        }
        out
    });
    for (i, r) in results.iter().enumerate() {
        assert_eq!(
            r.data.as_ref().unwrap().to_json_string(),
            format!(r#"{{"whoami":"user{i}","viewer":{{"shout":"USER{i}"}}}}"#)
        );
    }
}

#[test]
fn from_object_field_matches_from_value_on_typed_parents() {
    use artemis_server::{Id, ObjectField, OrderedMap, TypedObject, object_field};

    #[derive(Debug)]
    struct Item {
        id: Id,
        name: String,
        count: i64,
        score: f64,
        active: bool,
        note: Option<String>,
    }

    impl TypedObject for Item {
        fn type_name(&self) -> &'static str {
            "Item"
        }

        fn field(&self, name: &str) -> Option<ObjectField<'_>> {
            match name {
                "id" => Some(ObjectField::Str(self.id.as_str())),
                "name" => Some(ObjectField::Str(&self.name)),
                "count" => Some(ObjectField::Int(self.count)),
                "score" => Some(ObjectField::Float(self.score)),
                "active" => Some(ObjectField::Boolean(self.active)),
                "note" => Some(
                    self.note
                        .as_deref()
                        .map_or(ObjectField::Null, ObjectField::Str),
                ),
                "ownedMap" => Some(ObjectField::Owned(Value::Object(OrderedMap::new()))),
                _ => None,
            }
        }

        fn to_value_object(&self) -> OrderedMap<String, Value> {
            OrderedMap::new()
        }

        fn as_any(&self) -> &(dyn std::any::Any + Send + Sync + 'static) {
            self
        }

        fn into_any_arc(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync + 'static> {
            self
        }
    }

    let val = Value::Typed(Arc::new(Item {
        id: Id::from("abc"),
        name: "widget".to_owned(),
        count: 7,
        score: 2.5,
        active: true,
        note: None,
    }));

    assert_eq!(
        object_field::<Id>(&val, "Item", "id").unwrap(),
        Id::from("abc")
    );
    assert_eq!(
        object_field::<String>(&val, "Item", "name").unwrap(),
        "widget"
    );
    assert_eq!(object_field::<i64>(&val, "Item", "count").unwrap(), 7);
    assert_eq!(object_field::<i32>(&val, "Item", "count").unwrap(), 7);
    assert_eq!(object_field::<u32>(&val, "Item", "count").unwrap(), 7);
    assert_eq!(object_field::<u64>(&val, "Item", "count").unwrap(), 7);
    assert_eq!(object_field::<usize>(&val, "Item", "count").unwrap(), 7);
    assert!((object_field::<f64>(&val, "Item", "score").unwrap() - 2.5).abs() < f64::EPSILON);
    assert!((object_field::<f64>(&val, "Item", "count").unwrap() - 7.0).abs() < f64::EPSILON);
    assert!(object_field::<bool>(&val, "Item", "active").unwrap());
    assert_eq!(
        object_field::<Option<String>>(&val, "Item", "note").unwrap(),
        None
    );
    assert_eq!(
        object_field::<OrderedMap<String, Value>>(&val, "Item", "ownedMap")
            .unwrap()
            .len(),
        0
    );
    assert!(object_field::<i64>(&val, "Item", "name").is_err());
    assert!(object_field::<String>(&val, "Item", "count").is_err());
}

#[derive(Debug)]
struct RootObj {
    tag: String,
}

impl artemis_server::TypedObject for RootObj {
    fn type_name(&self) -> &'static str {
        "RootObj"
    }

    fn field(&self, name: &str) -> Option<artemis_server::ObjectField<'_>> {
        match name {
            "tag" => Some(artemis_server::ObjectField::Str(&self.tag)),
            _ => None,
        }
    }

    fn to_value_object(&self) -> OrderedMap<String, Value> {
        OrderedMap::new()
    }

    fn as_any(&self) -> &(dyn std::any::Any + Send + Sync + 'static) {
        self
    }

    fn into_any_arc(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync + 'static> {
        self
    }
}

#[test]
fn request_root_value_reaches_query_and_mutation_roots() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                rawParent: String
                typedTag: String!
            }
            type Mutation {
                echoRoot: String
            }
            ",
        )
        .query("rawParent", |ctx| {
            Ok(match ctx.parent_value() {
                Value::Null => None,
                _ => ctx.parent_field::<Option<String>>("token")?,
            })
        })
        .query("typedTag", |ctx| Ok(ctx.parent::<RootObj>()?.tag.clone()))
        .mutation("echoRoot", |ctx| {
            Ok(match ctx.parent_value() {
                Value::Null => None,
                _ => ctx.parent_field::<Option<String>>("token")?,
            })
        })
        .build()
        .unwrap();

    // Without root_value, root resolvers still see Value::Null.
    assert_eq!(
        data(&server, Request::new("{ rawParent }")),
        r#"{"rawParent":null}"#
    );

    // Query root sees Value::Object passed via Request::root_value.
    assert_eq!(
        data(
            &server,
            Request::new("{ rawParent }")
                .root_value(Value::object([("token", Value::from("q-root"))])),
        ),
        r#"{"rawParent":"q-root"}"#
    );

    // Query root also sees typed TypedObject values via Ctx::parent::<T>().
    assert_eq!(
        data(
            &server,
            Request::new("{ typedTag }").root_value(Arc::new(RootObj {
                tag: "typed-root".into(),
            })),
        ),
        r#"{"typedTag":"typed-root"}"#
    );

    // Mutation root sees Request::root_value.
    assert_eq!(
        data(
            &server,
            Request::new("mutation { echoRoot }")
                .root_value(Value::object([("token", Value::from("m-root"))])),
        ),
        r#"{"echoRoot":"m-root"}"#
    );
}

#[test]
fn request_root_value_reaches_subscription_root() {
    use artemis_server::stream;

    let server = Server::builder()
        .sdl(
            r"
            type Query { ok: Boolean }
            type Subscription { ticks: String! }
            ",
        )
        .query("ok", |_| Ok(true))
        .subscription("ticks", |ctx| {
            let setup_root = ctx
                .parent_field_value("token")
                .and_then(Value::as_str)
                .unwrap_or("none")
                .to_owned();
            Ok(stream::iter(vec![
                Value::object([("from_setup", Value::String(setup_root)), ("seq", 1.into())]),
                Value::object([
                    ("from_setup", Value::String("second".into())),
                    ("seq", 2.into()),
                ]),
            ]))
        })
        .subscription_event("ticks", |ctx| {
            let from_setup: String = ctx.parent_field("from_setup")?;
            let seq: i64 = ctx.parent_field("seq")?;
            Ok(format!("{from_setup}:{seq}"))
        })
        .build()
        .unwrap();

    // Subscription subscribe resolver sees Request::root_value while each event
    // resolver sees the event value emitted by the source stream.
    let events = artemis_test::block_on(async {
        let mut s = server
            .subscribe(
                Request::new("subscription { ticks }")
                    .root_value(Value::object([("token", Value::from("s-root"))])),
            )
            .await
            .expect("subscribed");
        let mut out = Vec::new();
        while let Some(resp) = s.next().await {
            out.push(resp);
        }
        out
    });
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].errors, []);
    assert_eq!(
        events[0].data.as_ref().unwrap().to_json_string(),
        r#"{"ticks":"s-root:1"}"#
    );
    assert_eq!(events[1].errors, []);
    assert_eq!(
        events[1].data.as_ref().unwrap().to_json_string(),
        r#"{"ticks":"second:2"}"#
    );
}

#[test]
fn data_arc_and_data_arc_opt_work_with_app_data_and_app_data_arc() {
    let db = Arc::new(Db {
        greeting: "ArcHi",
        calls: AtomicUsize::new(0),
    });
    let db_check = Arc::clone(&db);
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                fromAppDataArc: Boolean!
                fromAppData: String!
                optPresent: String
                optAbsent: String
                requestShadow: String!
            }
            ",
        )
        .app_data_arc(db)
        .app_data(Locale("en"))
        .query("fromAppDataArc", move |ctx| {
            // `data_arc` and `data_arc_opt` return the exact Arc registered via `app_data_arc`.
            let a = ctx.data_arc::<Db>()?;
            let b = ctx.data_arc_opt::<Db>().expect("present");
            Ok(Arc::ptr_eq(&a, &db_check) && Arc::ptr_eq(&a, &b))
        })
        .query("fromAppData", |ctx| {
            // `app_data(T)` wraps T in an Arc; `data_arc` / `data_arc_opt` share that Arc.
            let a = ctx.data_arc::<Locale>()?;
            let b = ctx.data_arc_opt::<Locale>().expect("present");
            assert!(Arc::ptr_eq(&a, &b));
            Ok(a.0)
        })
        .query("optPresent", |ctx| {
            Ok(ctx.data_arc_opt::<CurrentUser>().map(|u| u.0.clone()))
        })
        .query("optAbsent", |ctx| {
            Ok(ctx.data_arc_opt::<CurrentUser>().map(|u| u.0.clone()))
        })
        .query("requestShadow", |ctx| Ok(ctx.data_arc::<Locale>()?.0))
        .build()
        .unwrap();

    assert_eq!(
        data(
            &server,
            Request::new("{ fromAppDataArc fromAppData optAbsent }")
        ),
        r#"{"fromAppDataArc":true,"fromAppData":"en","optAbsent":null}"#
    );
    let req_user = Arc::new(CurrentUser("grace".into()));
    assert_eq!(
        data(
            &server,
            Request::new("{ optPresent requestShadow }")
                .data_arc(req_user)
                .data(Locale("de"))
        ),
        r#"{"optPresent":"grace","requestShadow":"de"}"#
    );
}

#[test]
fn entity_ctx_data_arc_and_data_arc_opt() {
    let db = Arc::new(Db {
        greeting: "EntityHi",
        calls: AtomicUsize::new(0),
    });
    let db_check = Arc::clone(&db);
    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { ping: Boolean }
            type Item @key(fields: "id") { id: ID! label: String! }
            "#,
        )
        .app_data_arc(db)
        .app_data(Locale("en"))
        .query("ping", |_| Ok(true))
        .entity("Item", move |ctx, rep| {
            let id = rep
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let db = ctx.data_arc::<Db>()?;
            assert!(Arc::ptr_eq(&db, &db_check));
            let locale = ctx.data_arc_opt::<Locale>().expect("locale");
            let user = ctx
                .data_arc_opt::<CurrentUser>()
                .map_or("anon".to_owned(), |u| u.0.clone());
            Ok(Value::object([
                ("id", Value::from(id.as_str())),
                (
                    "label",
                    Value::from(format!("{}:{}:{}:{id}", db.greeting, locale.0, user)),
                ),
            ]))
        })
        .build()
        .unwrap();

    let query = r#"{ _entities(representations: [{ __typename: "Item", id: "1" }]) { ... on Item { id label } } }"#;
    assert_eq!(
        data(&server, Request::new(query)),
        r#"{"_entities":[{"id":"1","label":"EntityHi:en:anon:1"}]}"#
    );
    assert_eq!(
        data(
            &server,
            Request::new(query).data_arc(Arc::new(CurrentUser("ada".into())))
        ),
        r#"{"_entities":[{"id":"1","label":"EntityHi:en:ada:1"}]}"#
    );
}

#[test]
fn missing_data_arc_wrapper_diagnostic_guides_to_inner_type() {
    let db = Arc::new(Db {
        greeting: "Hi",
        calls: AtomicUsize::new(0),
    });
    let server = Server::builder()
        .sdl("type Query { oops: String }")
        .expose_internal_errors(true)
        .app_data_arc(db)
        .query("oops", |ctx| {
            // Classic footgun: looking up `Arc<Db>` instead of `Db`.
            let db = ctx.data::<Arc<Db>>()?;
            Ok(db.greeting)
        })
        .build()
        .unwrap();

    let response = run(&server, Request::new("{ oops }"));
    assert_eq!(response.errors.len(), 1);
    let msg = &response.errors[0].message;
    assert!(
        msg.contains("ctx.data::<T>()") && msg.contains("ctx.data_arc::<T>()"),
        "expected helpful Arc<T> guidance in error message, got: {msg}"
    );
}

#[test]
fn context_data_and_from_ctx_traits() {
    use artemis_server::{Ctx, EntityCtx, Error, FromCtx, FromEntityCtx};

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct MarketContext {
        locale: &'static str,
        user: Option<String>,
    }

    impl FromCtx for MarketContext {
        fn from_ctx(ctx: &Ctx<'_>) -> Result<Self, Error> {
            let locale = ctx.data::<Locale>()?.0;
            let user = ctx.data_opt::<CurrentUser>().map(|u| u.0.clone());
            Ok(Self { locale, user })
        }
    }

    impl FromEntityCtx for MarketContext {
        fn from_entity_ctx(ctx: &EntityCtx<'_>) -> Result<Self, Error> {
            let locale = ctx.data::<Locale>()?.0;
            let user = ctx.data_opt::<CurrentUser>().map(|u| u.0.clone());
            Ok(Self { locale, user })
        }
    }

    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query {
                extracted: String!
                viaOwnedData: String!
            }
            type Item @key(fields: "id") { id: ID! tag: String! }
            "#,
        )
        .app_data(Locale("us"))
        .query("extracted", |ctx| {
            let market: MarketContext = ctx.extract()?;
            let opt: Option<MarketContext> = ctx.extract_opt()?;
            assert_eq!(opt.as_ref(), Some(&market));
            Ok(format!(
                "{}:{}",
                market.locale,
                market.user.as_deref().unwrap_or("anon")
            ))
        })
        .query("viaOwnedData", |ctx| {
            let owned: ContextData = ctx.context_data();
            Ok(async move {
                let locale = owned.data::<Locale>()?.0;
                let user = owned
                    .data_arc_opt::<CurrentUser>()
                    .map_or("anon".to_owned(), |u| u.0.clone());
                Ok(format!("{locale}:{user}"))
            })
        })
        .entity("Item", |ctx, rep| {
            let id = rep
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let market: MarketContext = ctx.extract()?;
            let owned: ContextData = ctx.extract()?;
            assert_eq!(owned.data::<Locale>()?.0, market.locale);
            Ok(Value::object([
                ("id", Value::from(id.as_str())),
                (
                    "tag",
                    Value::from(format!(
                        "{}:{}",
                        market.locale,
                        market.user.as_deref().unwrap_or("anon")
                    )),
                ),
            ]))
        })
        .build()
        .unwrap();

    assert_eq!(
        data(
            &server,
            Request::new(
                r#"{ extracted viaOwnedData _entities(representations: [{ __typename: "Item", id: "1" }]) { ... on Item { tag } } }"#
            )
            .data(CurrentUser("ada".into()))
        ),
        r#"{"extracted":"us:ada","viaOwnedData":"us:ada","_entities":[{"tag":"us:ada"}]}"#
    );
}

#[derive(Clone)]
struct LookaheadItem {
    id: &'static str,
    expensive: Option<&'static str>,
}

async fn lookahead_query_items(ctx: &Ctx<'_>) -> artemis_server::Result<Vec<Value>> {
    // Exercises `CtxInner::Owned` via `query_async_fn`.
    let ss: SelectionSetLookahead<'_> = ctx.selection_set();
    assert_eq!(ss.parent_return_type(), "Item");
    assert!(ss.contains("id"));
    assert!(ss.contains("detail/summary"));
    assert!(!ss.contains("skippedField"));

    let needs_expensive = ss.contains_any_of(&["detail/summary", "expensive"]);
    let fields: Vec<SelectedField<'_>> = ss.immediate_fields();
    let label_field = fields
        .iter()
        .find(|f| f.name() == "id")
        .expect("id selected");
    assert_eq!(label_field.response_name(), "itemId");
    assert_eq!(label_field.alias(), Some("itemId"));

    let items = [LookaheadItem {
        id: "1",
        expensive: needs_expensive.then_some("computed"),
    }];
    Ok(items
        .into_iter()
        .map(|it| {
            let mut entries = vec![("id", Value::from(it.id))];
            if let Some(exp) = it.expensive {
                entries.push(("expensive", Value::from(exp)));
            }
            Value::object(entries)
        })
        .collect())
}

async fn lookahead_resolve_detail(ctx: &Ctx<'_>) -> artemis_server::Result<Value> {
    // Exercises `CtxInner::Owned` inside a child `resolver_async_fn`.
    let ss = ctx.selection_set();
    assert_eq!(ss.parent_return_type(), "Detail");
    let summary = if ss.contains("summary") {
        "full-summary"
    } else {
        "unused"
    };
    Ok(Value::object([("summary", Value::from(summary))]))
}

#[test]
fn ctx_selection_set_works_in_sync_and_async_fn_resolvers() {
    let server = Server::builder()
        .sdl(
            r"
            type Query {
                summarySync: Summary!
                items: [Item!]!
            }
            type Summary {
                title: String!
                extra: String
            }
            type Item {
                id: ID!
                expensive: String
                skippedField: String
                detail: Detail
            }
            type Detail {
                summary: String!
                ignored: String
            }
            ",
        )
        .query("summarySync", |ctx| {
            // Exercises `CtxInner::Borrowed`.
            let ss = ctx.selection_set();
            assert_eq!(ss.parent_return_type(), "Summary");
            assert!(ss.contains("title"));
            assert!(!ss.contains("extra"));
            Ok(Value::object([("title", Value::from("ok"))]))
        })
        .query_async_fn("items", lookahead_query_items)
        .resolver_async_fn("Item", "detail", lookahead_resolve_detail)
        .build()
        .expect("server builds");

    let query = r"
        query ($includeDetail: Boolean!, $skipExtra: Boolean!) {
            summarySync {
                title
                extra @skip(if: $skipExtra)
            }
            items {
                itemId: id
                skippedField @include(if: false)
                ...ItemFrag @include(if: $includeDetail)
            }
        }
        fragment ItemFrag on Item {
            expensive
            detail {
                summary
            }
        }
    ";

    let resp = run(
        &server,
        Request::new(query)
            .variable("includeDetail", Value::Boolean(true))
            .variable("skipExtra", Value::Boolean(true)),
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.expect("data").to_json_string(),
        r#"{"summarySync":{"title":"ok"},"items":[{"itemId":"1","expensive":"computed","detail":{"summary":"full-summary"}}]}"#
    );
}

fn assert_wrapped_svc(
    label: &'static str,
    svc: &str,
    svc_arc: &Arc<WrappedSvcTest>,
    expected_app: &Arc<WrappedSvcTest>,
    expected_req: &Arc<WrappedSvcTest>,
) {
    match svc {
        "app-wrapped" => assert!(Arc::ptr_eq(svc_arc, expected_app), "{label}: app ptr"),
        "req-wrapped" => assert!(Arc::ptr_eq(svc_arc, expected_req), "{label}: req ptr"),
        "app-direct" | "req-direct" => {}
        other => panic!("{label}: unexpected svc {other}"),
    }
}

#[derive(Debug, PartialEq, Eq)]
struct WrappedSvcTest(&'static str);

#[derive(Debug, PartialEq, Eq)]
struct WrappedTagTest(&'static str);

fn build_wrapped_arc_server(
    label: &'static str,
    extra_app_entries: bool,
    direct_first: bool,
    app_svc: &Arc<WrappedSvcTest>,
    req_svc: &Arc<WrappedSvcTest>,
    app_tag: &Arc<WrappedTagTest>,
) -> Server {
    struct Pad<const N: usize>;

    let mut builder = Server::builder().sdl(
        r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query {
            check: String!
        }
        type Item @key(fields: "id") { id: ID! info: String! }
        "#,
    );
    if extra_app_entries {
        builder = builder
            .app_data(Pad::<0>)
            .app_data(Pad::<1>)
            .app_data(Pad::<2>)
            .app_data(Pad::<3>)
            .app_data(Pad::<4>)
            .app_data(Pad::<5>)
            .app_data(Pad::<6>)
            .app_data(Pad::<7>)
            .app_data(Pad::<8>)
            .app_data(Pad::<9>)
            .app_data(Pad::<10>)
            .app_data(Pad::<11>)
            .app_data(Pad::<12>);
    }
    if direct_first {
        builder = builder
            .app_data(WrappedSvcTest("app-direct"))
            .app_data(Arc::clone(app_svc));
    } else {
        builder = builder.app_data(Arc::clone(app_svc));
    }
    let (app_q, req_q, tag_q) = (
        Arc::clone(app_svc),
        Arc::clone(req_svc),
        Arc::clone(app_tag),
    );
    let (app_e, req_e, tag_e) = (
        Arc::clone(app_svc),
        Arc::clone(req_svc),
        Arc::clone(app_tag),
    );
    builder
        .query("check", move |ctx| {
            let svc = ctx.data::<WrappedSvcTest>()?;
            let svc_opt = ctx.data_opt::<WrappedSvcTest>().expect("data_opt");
            let svc_arc = ctx.data_arc::<WrappedSvcTest>()?;
            let svc_arc_opt = ctx.data_arc_opt::<WrappedSvcTest>().expect("data_arc_opt");
            let owned = ctx.context_data();
            assert_eq!(owned.data::<WrappedSvcTest>()?, svc);
            assert_eq!(owned.data_opt::<WrappedSvcTest>(), Some(svc_opt));
            assert!(Arc::ptr_eq(&owned.data_arc::<WrappedSvcTest>()?, &svc_arc));
            assert!(Arc::ptr_eq(
                &owned.data_arc_opt::<WrappedSvcTest>().unwrap(),
                &svc_arc_opt
            ));
            assert_wrapped_svc(label, svc.0, &svc_arc, &app_q, &req_q);
            if let Some(tag) = ctx.local_opt::<WrappedTagTest>() {
                assert_eq!(ctx.local::<WrappedTagTest>()?, tag);
                assert!(Arc::ptr_eq(&ctx.local_arc::<WrappedTagTest>()?, &tag_q));
            }
            Ok(svc.0)
        })
        .entity("Item", move |ctx, rep| {
            let id = rep
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let svc = ctx.data::<WrappedSvcTest>()?;
            assert_eq!(ctx.data_opt::<WrappedSvcTest>(), Some(svc));
            let svc_arc = ctx.data_arc::<WrappedSvcTest>()?;
            assert!(Arc::ptr_eq(
                &ctx.data_arc_opt::<WrappedSvcTest>().unwrap(),
                &svc_arc
            ));
            assert_wrapped_svc(label, svc.0, &svc_arc, &app_e, &req_e);
            if let Some(tag) = ctx.local_opt::<WrappedTagTest>() {
                assert_eq!(ctx.local::<WrappedTagTest>()?, tag);
                assert!(Arc::ptr_eq(&ctx.local_arc::<WrappedTagTest>()?, &tag_e));
            }
            Ok(Value::object([
                ("id", Value::from(id.as_str())),
                ("info", Value::from(svc.0)),
            ]))
        })
        .build()
        .expect("server builds")
}

fn check_wrapped_arc_entity_and_ctx(
    label: &'static str,
    extra_app_entries: bool,
    direct_first: bool,
) {
    let app_svc = Arc::new(WrappedSvcTest("app-wrapped"));
    let req_svc = Arc::new(WrappedSvcTest("req-wrapped"));
    let app_tag = Arc::new(WrappedTagTest("req-tag"));
    let server = build_wrapped_arc_server(
        label,
        extra_app_entries,
        direct_first,
        &app_svc,
        &req_svc,
        &app_tag,
    );

    let query = r#"{ check _entities(representations: [{ __typename: "Item", id: "1" }]) { ... on Item { info } } }"#;
    let expected_app = if direct_first {
        "app-direct"
    } else {
        "app-wrapped"
    };
    assert_eq!(
        data(&server, Request::new(query)),
        format!(r#"{{"check":"{expected_app}","_entities":[{{"info":"{expected_app}"}}]}}"#),
        "{label}: app data"
    );
    assert_eq!(
        data(
            &server,
            Request::new(query)
                .data(Arc::clone(&req_svc))
                .local(Arc::clone(&app_tag))
        ),
        r#"{"check":"req-wrapped","_entities":[{"info":"req-wrapped"}]}"#,
        "{label}: request wrapped Arc shadows app"
    );
    assert_eq!(
        data(
            &server,
            Request::new(query).data(WrappedSvcTest("req-direct"))
        ),
        r#"{"check":"req-direct","_entities":[{"info":"req-direct"}]}"#,
        "{label}: request direct shadows app"
    );
}

#[test]
fn app_data_and_request_data_wrapped_arc_across_ctx_entity_ctx_and_context_data() {
    // AppData::One (wrapped Arc only).
    check_wrapped_arc_entity_and_ctx("one", false, false);
    // AppData::Many small (<= 12) with direct + wrapped Arc precedence.
    check_wrapped_arc_entity_and_ctx("many-small-precedence", false, true);
    // AppData::Many large (> 12) with wrapped Arc only and with direct + wrapped Arc precedence.
    check_wrapped_arc_entity_and_ctx("many-large-wrapped", true, false);
    check_wrapped_arc_entity_and_ctx("many-large-precedence", true, true);
}

#[test]
fn app_data_many_small_wrapped_arc_without_direct() {
    #[derive(Debug, PartialEq, Eq)]
    struct Svc(&'static str);
    #[derive(Debug, PartialEq, Eq)]
    struct Other(u32);

    let svc = Arc::new(Svc("small-many"));
    let expected = Arc::clone(&svc);
    let server = Server::builder()
        .sdl("type Query { svc: String! }")
        .app_data(Other(1))
        .app_data(svc)
        .query("svc", move |ctx| {
            let s = ctx.data::<Svc>()?;
            assert!(Arc::ptr_eq(&ctx.data_arc::<Svc>()?, &expected));
            assert_eq!(ctx.data::<Other>()?.0, 1);
            Ok(s.0)
        })
        .build()
        .expect("server builds");

    assert_eq!(
        data(&server, Request::new("{ svc }")),
        r#"{"svc":"small-many"}"#
    );
}

#[test]
#[allow(clippy::too_many_lines)]
fn request_ctx_generic_helper_works_for_ctx_and_entity_ctx() {
    use std::collections::HashMap;
    use std::future::Future;
    use std::time::Duration;

    use artemis_dataloader::BatchLoader;
    use artemis_server::{
        CacheControlScope, CacheHint, Error, FromRequestCtx, LocalContext, RequestCtx,
        impl_from_request_ctx,
    };

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct AppBadge(&'static str);

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct ReqTenant(String);

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct LocalFlag(&'static str);

    #[derive(Clone)]
    struct TagLoader {
        prefix: &'static str,
    }

    impl BatchLoader for TagLoader {
        type Key = String;
        type Value = String;
        type Error = std::convert::Infallible;

        fn load_batch(
            &self,
            keys: &[String],
        ) -> impl Future<Output = Result<HashMap<String, String>, Self::Error>> + Send {
            let prefix = self.prefix;
            let map = keys
                .iter()
                .map(|k| (k.clone(), format!("{prefix}:{k}")))
                .collect();
            std::future::ready(Ok(map))
        }
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct SummaryExt {
        tenant: String,
    }

    impl FromRequestCtx for SummaryExt {
        fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
            Ok(Self {
                tenant: ctx.data::<ReqTenant>()?.0.clone(),
            })
        }
    }

    impl_from_request_ctx!(SummaryExt);

    fn inspect_shared(
        ctx: &impl RequestCtx,
        key: &str,
        expect_timeout: bool,
        want_field: &str,
    ) -> Result<
        (
            String,
            artemis_dataloader::DataLoader<TagLoader>,
            artemis_dataloader::DataLoader<TagLoader>,
        ),
        Error,
    > {
        let badge = ctx.data::<AppBadge>()?.0;
        assert_eq!(ctx.data_opt::<AppBadge>().map(|b| b.0), Some(badge));
        assert_eq!(ctx.data_arc::<AppBadge>()?.0, badge);
        assert_eq!(ctx.data_arc_opt::<AppBadge>().map(|b| b.0), Some(badge));

        let tenant = ctx.data::<ReqTenant>()?.0.clone();
        assert_eq!(
            ctx.data_opt::<ReqTenant>().map(|t| t.0.as_str()),
            Some(tenant.as_str())
        );
        assert_eq!(ctx.data_arc::<ReqTenant>()?.0, tenant);
        assert_eq!(
            ctx.data_arc_opt::<ReqTenant>().map(|t| t.0.clone()),
            Some(tenant.clone())
        );

        let missing: Result<&u128, Error> = ctx.data::<u128>();
        assert!(missing.is_err());

        let owned = ctx.context_data();
        assert_eq!(owned.data::<ReqTenant>()?.0, tenant);

        let flag = ctx.local::<LocalFlag>()?.0;
        assert_eq!(ctx.local_opt::<LocalFlag>().map(|f| f.0), Some(flag));
        assert_eq!(ctx.local_arc::<LocalFlag>()?.0, flag);
        assert_eq!(
            ctx.local_context().get::<LocalFlag>().map(|f| f.0),
            Some(flag)
        );

        assert!(ctx.schema().type_def("Item").is_some());
        let trace = ctx
            .request_extensions()
            .and_then(|e| e.get("trace"))
            .and_then(Value::as_str)
            .unwrap_or("-");
        assert!(ctx.selection_set().contains(want_field) || want_field.is_empty());

        if expect_timeout {
            assert!(ctx.cancellation().is_some());
            assert!(ctx.deadline().is_some());
            assert!(ctx.remaining_timeout().is_some());
            assert!(!ctx.is_cancelled());
        } else {
            assert!(ctx.cancellation().is_none());
            assert!(ctx.deadline().is_none());
            assert!(ctx.remaining_timeout().is_none());
            assert!(!ctx.is_cancelled());
        }

        ctx.set_response_header("x-shared", key.to_owned());
        ctx.append_response_header("x-append", key.to_owned());
        ctx.response_headers().append("x-handle", key.to_owned());
        ctx.set_cache_hint(CacheHint {
            max_age: Some(60),
            scope: Some(CacheControlScope::Public),
        });

        let extracted: SummaryExt = ctx.extract()?;
        assert_eq!(extracted.tenant, tenant);
        let extracted_opt: Option<SummaryExt> = ctx.extract_opt()?;
        assert_eq!(extracted_opt.as_ref(), Some(&extracted));
        let owned_via_extract: ContextData = ctx.extract()?;
        assert_eq!(owned_via_extract.data::<AppBadge>()?.0, badge);
        let local_via_extract: LocalContext = ctx.extract()?;
        assert_eq!(
            local_via_extract.get::<LocalFlag>().map(|f| f.0),
            Some(flag)
        );

        let typed_loader = ctx.loader::<TagLoader>()?;
        let named_loader = ctx.loader_named::<TagLoader>("alt")?;
        Ok((
            format!("{badge}:{tenant}:{flag}:{trace}"),
            typed_loader,
            named_loader,
        ))
    }

    let make_server = |timeout: Option<Duration>| {
        Server::builder()
            .sdl(
                r#"
                extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
                type Query { check: String! }
                type Item @key(fields: "id") { id: ID! info: String! }
                "#,
            )
            .app_data(AppBadge("app"))
            .timeout(timeout)
            .loader(TagLoader { prefix: "typed" })
            .loader_factory_named("alt", || {
                artemis_dataloader::DataLoader::new(TagLoader { prefix: "named" })
            })
            .query("check", move |ctx| {
                // Verify inherent `Ctx::data` lifetime is NOT shadowed when
                // `RequestCtx` is in scope.
                let borrowed_badge: &str = ctx.data::<AppBadge>()?.0;
                assert_eq!(borrowed_badge, "app");

                let (summary, typed, named) =
                    inspect_shared(&ctx, "q", timeout.is_some(), "")?;
                Ok(async move {
                    let a = typed.load("1".to_owned()).await?.unwrap_or_default();
                    let b = named.load("1".to_owned()).await?.unwrap_or_default();
                    Ok(format!("{summary}:{a}:{b}"))
                })
            })
            .entity("Item", move |ctx, rep| {
                let id = rep
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let (summary, typed, named) =
                    inspect_shared(&ctx, "e", timeout.is_some(), "info")?;
                Ok(async move {
                    let a = typed.load(id.clone()).await?.unwrap_or_default();
                    let b = named.load(id.clone()).await?.unwrap_or_default();
                    Ok(Value::object([
                        ("id", Value::from(id)),
                        ("info", Value::from(format!("{summary}:{a}:{b}"))),
                    ]))
                })
            })
            .build()
            .expect("server builds")
    };

    let make_req = || {
        let mut exts = OrderedMap::new();
        exts.insert("trace".to_owned(), Value::from("t7"));
        Request::new(
            r#"{ check _entities(representations: [{ __typename: "Item", id: "9" }]) { ... on Item { info } } }"#,
        )
        .data(ReqTenant("acme".into()))
        .local(LocalFlag("eu"))
        .extensions(exts)
    };

    // Without timeout
    let no_timeout_resp = run(&make_server(None), make_req());
    assert!(
        no_timeout_resp.errors.is_empty(),
        "{:?}",
        no_timeout_resp.errors
    );
    assert_eq!(
        no_timeout_resp.data.unwrap().to_json_string(),
        r#"{"check":"app:acme:eu:t7:typed:1:named:1","_entities":[{"info":"app:acme:eu:t7:typed:9:named:9"}]}"#
    );
    assert!(!no_timeout_resp.headers.is_empty());

    // With timeout (cancellation, deadline, remaining_timeout populated)
    let timeout_resp = run(&make_server(Some(Duration::from_secs(5))), make_req());
    assert!(timeout_resp.errors.is_empty(), "{:?}", timeout_resp.errors);
    assert_eq!(
        timeout_resp.data.unwrap().to_json_string(),
        r#"{"check":"app:acme:eu:t7:typed:1:named:1","_entities":[{"info":"app:acme:eu:t7:typed:9:named:9"}]}"#
    );
    let headers: Vec<(&str, &str)> = timeout_resp
        .headers
        .iter()
        .map(|h| (h.name.as_ref(), h.value.as_ref()))
        .collect();
    assert!(headers.contains(&("x-append", "q")));
    assert!(headers.contains(&("x-append", "e")));
    assert!(headers.contains(&("x-handle", "q")));
    assert!(headers.contains(&("x-handle", "e")));
    assert!(headers.iter().any(|(k, _)| *k == "x-shared"));
}

#[test]
#[allow(clippy::too_many_lines)]
fn from_request_ctx_and_bridge_macro() {
    use artemis_server::{
        EntityCtx, Error, FieldError, FromCtx, FromEntityCtx, FromRequestCtx, LocalContext,
        RequestCtx, impl_from_request_ctx,
    };

    struct Token(String);

    #[derive(Debug)]
    struct BadToken;

    impl std::fmt::Display for BadToken {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("bad token")
        }
    }

    impl std::error::Error for BadToken {}

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct SimpleReq(String);

    impl FromRequestCtx for SimpleReq {
        fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
            Ok(Self(ctx.data::<Token>()?.0.clone()))
        }
    }
    impl_from_request_ctx!(SimpleReq);

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct MultiA(&'static str);
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct MultiB(&'static str);

    impl FromRequestCtx for MultiA {
        fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
            Ok(Self(ctx.data::<Locale>()?.0))
        }
    }
    impl FromRequestCtx for MultiB {
        fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
            Ok(Self(ctx.data::<Locale>()?.0))
        }
    }
    impl_from_request_ctx!(MultiA, MultiB,);

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct GenericReq<T>(T);

    impl<T: Clone + Send + Sync + 'static> FromRequestCtx for GenericReq<T> {
        fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
            Ok(Self(ctx.data::<T>()?.clone()))
        }
    }
    impl_from_request_ctx!(for [T: Clone + Send + Sync + 'static] GenericReq<T>);

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct WhereReq<T>(T);

    impl<T> FromRequestCtx for WhereReq<T>
    where
        T: Clone + Send + Sync + 'static,
    {
        fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
            Ok(Self(ctx.data::<T>()?.clone()))
        }
    }
    impl_from_request_ctx!(for [T] WhereReq<T> where T: Clone + Send + Sync + 'static);

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct StrictToken(String);

    impl FromRequestCtx for StrictToken {
        fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
            Self::from_request_ctx_opt(ctx)?
                .ok_or_else(|| Error::new("token required").with_code(codes::UNAUTHENTICATED))
        }

        fn from_request_ctx_opt(ctx: &impl RequestCtx) -> Result<Option<Self>, Error> {
            let Some(tok) = ctx.data_opt::<Token>() else {
                return Ok(None);
            };
            let Some(user) = tok.0.strip_prefix("ok:") else {
                return Err(BadToken.into());
            };
            Ok(Some(Self(user.to_owned())))
        }
    }
    impl_from_request_ctx!(StrictToken);

    // Backwards compatibility: standalone FromCtx / FromEntityCtx extractors
    // continue to work alongside FromRequestCtx.
    struct LegacyOnly(&'static str);
    impl FromCtx for LegacyOnly {
        fn from_ctx(ctx: &Ctx<'_>) -> Result<Self, Error> {
            Ok(Self(ctx.data::<Locale>()?.0))
        }
    }
    struct LegacyEntityOnly(&'static str);
    impl FromEntityCtx for LegacyEntityOnly {
        fn from_entity_ctx(ctx: &EntityCtx<'_>) -> Result<Self, Error> {
            Ok(Self(ctx.data::<Locale>()?.0))
        }
    }

    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query {
                all: String!
                optStrict: String
                reqStrict: String
            }
            type Item @key(fields: "id") {
                id: ID!
                info: String!
            }
            "#,
        )
        .app_data(Locale("us"))
        .map_error(|e: &BadToken| {
            FieldError::new(e.to_string())
                .with_extension("code", Value::from(codes::UNAUTHENTICATED))
        })
        .query("all", |ctx| {
            let simple: SimpleReq = ctx.extract()?;
            let multi_a: MultiA = ctx.extract()?;
            let multi_b: MultiB = ctx.extract()?;
            let generic: GenericReq<u32> = ctx.extract()?;
            let where_req: WhereReq<u32> = ctx.extract()?;
            let leg: LegacyOnly = ctx.extract()?;
            let lc: LocalContext = ctx.extract()?;
            let cd: ContextData = ctx.extract()?;
            assert_eq!(cd.data::<Locale>()?.0, leg.0);
            assert!(lc.get::<u32>().is_none());
            Ok(format!(
                "{}:{}:{}:{}:{}",
                simple.0, multi_a.0, multi_b.0, generic.0, where_req.0
            ))
        })
        .query("optStrict", |ctx| {
            let via_option: Option<StrictToken> = ctx.extract()?;
            let via_method: Option<StrictToken> = ctx.extract_opt()?;
            let via_trait: Option<StrictToken> = RequestCtx::extract(&ctx)?;
            let via_trait_opt: Option<StrictToken> = RequestCtx::extract_opt(&ctx)?;
            assert_eq!(via_option, via_method);
            assert_eq!(via_option, via_trait);
            assert_eq!(via_option, via_trait_opt);
            Ok(via_option.map(|t| t.0))
        })
        .query("reqStrict", |ctx| {
            let t: StrictToken = ctx.extract()?;
            Ok(t.0)
        })
        .entity("Item", |ctx, rep| {
            let id = rep
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let a: MultiA = ctx.extract()?;
            let b: MultiB = ctx.extract()?;
            let g: GenericReq<u32> = ctx.extract()?;
            let w: WhereReq<u32> = ctx.extract()?;
            let leg: LegacyEntityOnly = ctx.extract()?;
            let opt: Option<StrictToken> = ctx.extract()?;
            let opt2: Option<StrictToken> = ctx.extract_opt()?;
            let trait_opt: Option<StrictToken> = RequestCtx::extract_opt(&ctx)?;
            assert_eq!(opt, opt2);
            assert_eq!(opt, trait_opt);
            let lc: LocalContext = ctx.extract()?;
            assert!(lc.get::<u32>().is_none());
            let who = opt.as_ref().map_or("anon", |t| t.0.as_str());
            Ok(Value::object([
                ("id", Value::from(id)),
                (
                    "info",
                    Value::from(format!("{}:{}:{}:{}:{}:{who}", a.0, b.0, g.0, w.0, leg.0)),
                ),
            ]))
        })
        .build()
        .expect("server builds");

    // Valid token
    let ok = run(
        &server,
        Request::new(
            r#"{ all optStrict reqStrict _entities(representations: [{ __typename: "Item", id: "1" }]) { ... on Item { info } } }"#,
        )
        .data(Token("ok:ada".into()))
        .data(7_u32),
    );
    assert!(ok.errors.is_empty(), "{:?}", ok.errors);
    assert_eq!(
        ok.data.unwrap().to_json_string(),
        r#"{"all":"ok:ada:us:us:7:7","optStrict":"ada","reqStrict":"ada","_entities":[{"info":"us:us:7:7:us:ada"}]}"#
    );

    // Absent token: optStrict is null, entity sees anon, reqStrict fails.
    let absent = run(
        &server,
        Request::new(
            r#"{ optStrict reqStrict _entities(representations: [{ __typename: "Item", id: "1" }]) { ... on Item { info } } }"#,
        )
        .data(7_u32),
    );
    assert_eq!(absent.errors.len(), 1);
    assert_eq!(absent.errors[0].message, "token required");
    assert_eq!(
        absent.data.unwrap().to_json_string(),
        r#"{"optStrict":null,"reqStrict":null,"_entities":[{"info":"us:us:7:7:us:anon"}]}"#
    );

    // Malformed token: custom from_request_ctx_opt error propagates everywhere!
    let bad = run(
        &server,
        Request::new(
            r#"{ optStrict reqStrict _entities(representations: [{ __typename: "Item", id: "1" }]) { ... on Item { info } } }"#,
        )
        .data(Token("garbage".into()))
        .data(7_u32),
    );
    assert_eq!(bad.errors.len(), 3, "{:?}", bad.errors);
    for err in &bad.errors {
        assert_eq!(err.message, "bad token");
        assert_eq!(
            err.extensions.get("code"),
            Some(&Value::from(codes::UNAUTHENTICATED))
        );
    }
}
