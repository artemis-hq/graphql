//! Subscriptions through the server: registration and every startup
//! verification failure, context and DI in subscribe and event resolvers,
//! fresh dataloaders per event, error mapping and masking at both stages,
//! `execute` vs `subscribe` for each operation type, concurrent
//! subscriptions, directive wirings, and a federation subgraph.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use crate::common::{build_err, message, problems};
use artemis_core::executor::SUBSCRIPTION_NEEDS_STREAM_MESSAGE;
use artemis_dataloader::BatchLoader;
use artemis_server::stream::{self, Stream};
use artemis_server::{
    DiagnosticCode, Error, ErrorOrigin, EventStream, FieldError, Request, Requirements, Response,
    ResponseStream, Server, ServerBuilder, ToFieldError, Value,
};

const SDL: &str = r#"
    type Query { hello: String }
    type Mutation { bump: Int }
    type Post { id: Int! title: String author: Author }
    type Author { id: Int! name: String! }
    type Subscription {
        postAdded(prefix: String = ""): Post!
        ticks(count: Int!): Int!
    }
"#;

fn base() -> ServerBuilder {
    Server::builder()
        .sdl(SDL)
        .query("hello", |_| Ok("world"))
        .mutation("bump", |_| Ok(1))
}

/// A server where `postAdded` streams posts from `feed` and `ticks` counts.
fn server(feed: &Feed) -> Server {
    with_streams(base(), feed).build().expect("valid server")
}

fn with_streams(builder: ServerBuilder, feed: &Feed) -> ServerBuilder {
    let feed = feed.clone();
    builder
        .subscription("postAdded", move |_ctx| Ok(feed.subscribe()))
        .subscription("ticks", |ctx| {
            let count: i64 = ctx.arg("count")?;
            Ok(stream::iter(0..count))
        })
}

use crate::common::rt;

#[allow(clippy::result_large_err)] // Mirrors `Server::subscribe`.
fn subscribe(server: &Server, request: Request) -> Result<ResponseStream, Response> {
    rt().block_on(server.subscribe(request))
}

fn next(stream: &mut ResponseStream) -> Option<String> {
    rt().block_on(stream.next()).map(|r| r.to_json_string())
}

fn post(id: i64) -> Value {
    Value::object([
        ("id", Value::Int(id)),
        ("title", Value::from(format!("Post {id}"))),
    ])
}

// ---------------------------------------------------------------------------
// A fan-out feed of `Result<Value, Error>` events.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Queue {
    items: std::collections::VecDeque<Result<Value, Error>>,
    waker: Option<Waker>,
    closed: bool,
}

#[derive(Clone, Default)]
struct Feed {
    queues: Arc<Mutex<Vec<std::sync::Weak<Mutex<Queue>>>>>,
}

struct FeedStream(Arc<Mutex<Queue>>);

impl Stream for FeedStream {
    type Item = Result<Value, Error>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut q = self.0.lock().unwrap();
        if let Some(item) = q.items.pop_front() {
            return Poll::Ready(Some(item));
        }
        if q.closed {
            return Poll::Ready(None);
        }
        q.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Feed {
    fn subscribe(&self) -> FeedStream {
        let q = Arc::new(Mutex::new(Queue::default()));
        self.queues.lock().unwrap().push(Arc::downgrade(&q));
        FeedStream(q)
    }

    /// Deliver to every live subscriber; returns how many there are.
    fn push(&self, item: impl Fn() -> Result<Value, Error>) -> usize {
        let mut queues = self.queues.lock().unwrap();
        queues.retain(|q| q.strong_count() > 0);
        for q in queues.iter().filter_map(std::sync::Weak::upgrade) {
            let mut q = q.lock().unwrap();
            q.items.push_back(item());
            if let Some(w) = q.waker.take() {
                w.wake();
            }
        }
        queues.len()
    }

    fn publish(&self, value: &Value) -> usize {
        self.push(|| Ok(value.clone()))
    }

    fn live(&self) -> usize {
        let mut queues = self.queues.lock().unwrap();
        queues.retain(|q| q.strong_count() > 0);
        queues.len()
    }
}

// ---------------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------------

#[test]
fn subscription_streams_one_response_per_event() {
    let feed = Feed::default();
    let server = server(&feed);
    let mut s = subscribe(
        &server,
        Request::new("subscription { postAdded { id title } }"),
    )
    .unwrap();
    feed.publish(&post(1));
    feed.publish(&post(2));
    assert_eq!(
        next(&mut s).unwrap(),
        r#"{"data":{"postAdded":{"id":1,"title":"Post 1"}}}"#
    );
    assert_eq!(
        next(&mut s).unwrap(),
        r#"{"data":{"postAdded":{"id":2,"title":"Post 2"}}}"#
    );
    drop(s);
    assert_eq!(feed.live(), 0, "dropping the stream drops the source");

    let mut s = subscribe(&server, Request::new("subscription { ticks(count: 2) }")).unwrap();
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"ticks":0}}"#);
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"ticks":1}}"#);
    assert_eq!(next(&mut s), None);
}

#[test]
fn async_and_typed_subscribe_resolvers() {
    let server = base()
        .subscription("postAdded", |ctx| {
            let prefix: Result<String, Error> = ctx.arg("prefix");
            let prefix = prefix.unwrap_or_default();
            async move {
                // A named, boxed stream of typed events.
                let events: EventStream<Value> = Box::pin(stream::iter((1..=2).map(move |i| {
                    Ok(Value::object([
                        ("id", Value::Int(i)),
                        ("title", Value::from(format!("{prefix}{i}"))),
                    ]))
                })));
                Ok(events)
            }
        })
        .subscription("ticks", |ctx| {
            let count: i64 = ctx.arg("count")?;
            Ok(async move { Ok(stream::iter(0..count)) })
        })
        .build()
        .unwrap();
    let mut s = subscribe(
        &server,
        Request::new(r#"subscription { postAdded(prefix: "p") { title } }"#),
    )
    .unwrap();
    assert_eq!(
        next(&mut s).unwrap(),
        r#"{"data":{"postAdded":{"title":"p1"}}}"#
    );
    assert_eq!(
        next(&mut s).unwrap(),
        r#"{"data":{"postAdded":{"title":"p2"}}}"#
    );
    assert_eq!(next(&mut s), None);

    let mut s = subscribe(&server, Request::new("subscription { ticks(count: 1) }")).unwrap();
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"ticks":0}}"#);
    // A failing setup is a request error.
    let err = subscribe(
        &server,
        Request::new("subscription ($n: Int!) { ticks(count: $n) }").variable("n", "x"),
    )
    .unwrap_err();
    assert!(err.data.is_none());
}

#[test]
fn event_resolver_maps_each_event() {
    let feed = Feed::default();
    let server = with_streams(base(), &feed)
        .subscription_event("postAdded", |ctx| {
            let id = ctx.parent_value().as_i64().unwrap_or_default();
            let prefix: String = ctx.arg("prefix")?;
            Ok(Value::object([
                ("id", Value::Int(id)),
                ("title", Value::from(format!("{prefix}#{id}"))),
            ]))
        })
        .subscription_event("ticks", |ctx| {
            let n = ctx.parent_value().as_i64().unwrap_or_default();
            async move { Ok(n * 10) }
        })
        .build()
        .unwrap();
    let mut s = subscribe(
        &server,
        Request::new(r#"subscription { postAdded(prefix: "P") { id title } }"#),
    )
    .unwrap();
    feed.publish(&Value::Int(7));
    assert_eq!(
        next(&mut s).unwrap(),
        r#"{"data":{"postAdded":{"id":7,"title":"P#7"}}}"#
    );
    let mut s = subscribe(&server, Request::new("subscription { ticks(count: 2) }")).unwrap();
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"ticks":0}}"#);
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"ticks":10}}"#);
}

/// The escape hatch: any `artemis-core` `SubscriptionResolver`.
#[test]
fn core_subscription_resolver_on_the_subscription_root() {
    let server = base()
        .subscription("postAdded", |_| Ok(stream::iter(Vec::<Value>::new())))
        .subscription_impl(
            "ticks",
            artemis_core::SyncSubscriber(|_ctx: artemis_core::ResolveContext<'_>| {
                Ok(artemis_core::subscription::event_stream(stream::iter([
                    Ok(Value::Int(42)),
                ])))
            }),
        )
        .build()
        .unwrap();
    let mut s = subscribe(&server, Request::new("subscription { ticks(count: 0) }")).unwrap();
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"ticks":42}}"#);
}

// ---------------------------------------------------------------------------
// Startup verification
// ---------------------------------------------------------------------------

#[test]
fn a_subscription_field_without_subscribe_resolver_fails_startup() {
    let err = build_err(base().subscription("ticks", |_| Ok(stream::iter(0..1_i64))));
    assert_eq!(
        problems(&err),
        vec![(
            DiagnosticCode::MissingSubscribeResolver,
            Some("Subscription.postAdded".into())
        )]
    );
    assert!(
        message(&err, DiagnosticCode::MissingSubscribeResolver)
            .contains("ServerBuilder::subscription")
    );
    // Not required without root-field requirements.
    base()
        .requirements(Requirements::none())
        .build()
        .expect("no requirements");
}

#[test]
fn a_field_resolver_on_a_subscription_field_fails_startup() {
    let err = build_err(
        with_streams(base(), &Feed::default())
            .resolver("Subscription", "ticks", |_| Ok(1))
            .property_field("Subscription", "postAdded"),
    );
    assert_eq!(
        problems(&err),
        vec![
            (
                DiagnosticCode::ResolverOnSubscriptionField,
                Some("Subscription.ticks".into())
            ),
            (
                DiagnosticCode::ResolverOnSubscriptionField,
                Some("Subscription.postAdded".into())
            ),
        ]
    );
    let text = err.to_string();
    assert!(text.contains("ServerBuilder::subscription_event"), "{text}");
}

#[test]
fn a_subscribe_resolver_without_a_subscription_root_fails_startup() {
    let resolver = || {
        artemis_core::SyncSubscriber(|_: artemis_core::ResolveContext<'_>| {
            Ok(artemis_core::subscription::event_stream(stream::iter(None)))
        })
    };
    // On a schema without a subscription root (both closure and trait forms).
    for err in [
        build_err(
            Server::builder()
                .sdl("type Query { a: Int }")
                .query("a", |_| Ok(1))
                .subscription("a", |_| Ok(stream::iter(0..1_i64))),
        ),
        build_err(
            Server::builder()
                .sdl("type Query { a: Int }")
                .query("a", |_| Ok(1))
                .subscription_impl("a", resolver()),
        ),
    ] {
        assert_eq!(
            problems(&err),
            vec![(
                DiagnosticCode::UnknownType,
                Some("<subscription root>.a".into())
            )]
        );
        assert!(
            err.to_string().contains("no subscription root type"),
            "{err}"
        );
    }
}

#[test]
fn an_event_resolver_needs_a_subscribe_resolver_and_a_subscription_field() {
    let err = build_err(
        base()
            .requirements(Requirements::none())
            .subscription_event("ticks", |_| Ok(1))
            .resolver_impl("Post", "title", artemis_server::PropertyResolver),
    );
    assert_eq!(
        problems(&err),
        vec![(
            DiagnosticCode::MissingSubscribeResolver,
            Some("Subscription.ticks".into())
        )]
    );
    assert!(err.to_string().contains("event resolver is registered"));
}

#[test]
fn duplicate_and_unknown_subscription_registrations_fail_startup() {
    let err = build_err(
        with_streams(base(), &Feed::default())
            .subscription("ticks", |_| Ok(stream::iter(0..1_i64)))
            .subscription("tickz", |_| Ok(stream::iter(0..1_i64)))
            .subscription_event("ticks", |_| Ok(1))
            .subscription_event("ticks", |_| Ok(2)),
    );
    let problems = problems(&err);
    assert!(problems.contains(&(
        DiagnosticCode::DuplicateResolver,
        Some("Subscription.ticks".into())
    )));
    assert!(problems.contains(&(
        DiagnosticCode::UnknownField,
        Some("Subscription.tickz".into())
    )));
    assert_eq!(problems.len(), 3, "{err}");
    assert!(err.to_string().contains("Did you mean"), "{err}");
}

#[test]
fn a_renamed_subscription_root_is_verified_by_its_name() {
    let err = build_err(
        Server::builder()
            .sdl(
                "schema { query: Q subscription: Events } type Q { a: Int } type Events { e: Int }",
            )
            .query("a", |_| Ok(1))
            .resolver("Events", "e", |_| Ok(1)),
    );
    assert_eq!(
        problems(&err),
        vec![
            (
                DiagnosticCode::ResolverOnSubscriptionField,
                Some("Events.e".into())
            ),
            (
                DiagnosticCode::MissingSubscribeResolver,
                Some("Events.e".into())
            ),
        ]
    );
    Server::builder()
        .sdl("schema { query: Q subscription: Events } type Q { a: Int } type Events { e: Int }")
        .query("a", |_| Ok(1))
        .subscription("e", |_| Ok(stream::iter(0..1_i64)))
        .build()
        .expect("subscribe resolver on the renamed root");
}

// ---------------------------------------------------------------------------
// Context and DI
// ---------------------------------------------------------------------------

struct Greeting(&'static str);
#[derive(Clone)]
struct User(&'static str);

#[test]
fn subscribe_and_event_resolvers_see_app_and_request_data() {
    let server = base()
        .app_data(Greeting("hi"))
        .subscription("postAdded", |ctx| {
            let user = ctx.data::<User>()?.0;
            let greeting = ctx.data::<Greeting>()?.0;
            Ok(stream::iter([format!("{greeting} {user}")]))
        })
        .subscription_event("postAdded", |ctx| {
            let user = ctx.data::<User>()?.0;
            let text = ctx.parent_value().as_str().unwrap_or_default();
            Ok(Value::object([
                ("id", Value::Int(1)),
                ("title", Value::from(format!("{text} / event sees {user}"))),
            ]))
        })
        .subscription("ticks", |_| Ok(stream::iter(0..1_i64)))
        .build()
        .unwrap();
    let mut s = subscribe(
        &server,
        Request::new("subscription { postAdded { title } }").data(User("ada")),
    )
    .unwrap();
    assert_eq!(
        next(&mut s).unwrap(),
        r#"{"data":{"postAdded":{"title":"hi ada / event sees ada"}}}"#
    );
}

// ---------------------------------------------------------------------------
// Fresh dataloaders per event
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Authors {
    batches: Arc<Mutex<Vec<Vec<i64>>>>,
    names: Arc<Mutex<HashMap<i64, String>>>,
}

impl BatchLoader for Authors {
    type Key = i64;
    type Value = Value;
    type Error = std::convert::Infallible;
    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, Value>, Self::Error>> + Send {
        let mut sorted = keys.to_vec();
        sorted.sort_unstable();
        self.batches.lock().unwrap().push(sorted);
        let names = self.names.lock().unwrap();
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| {
                let name = names
                    .get(&k)
                    .cloned()
                    .unwrap_or_else(|| format!("author {k}"));
                (
                    k,
                    Value::object([("id", Value::Int(k)), ("name", Value::from(name))]),
                )
            })
            .collect()))
    }
}

fn loader_server(feed: &Feed, authors: &Authors) -> Server {
    let subscribe_loads = Arc::new(AtomicUsize::new(0));
    let feed = feed.clone();
    base()
        .loader(authors.clone())
        .subscription("postAdded", move |ctx| {
            // The subscription's own scope has the loaders too.
            ctx.loader::<Authors>()?;
            subscribe_loads.fetch_add(1, Ordering::SeqCst);
            Ok(feed.subscribe())
        })
        .subscription("ticks", |_| Ok(stream::iter(0..1_i64)))
        .resolver("Post", "author", |ctx| {
            let loader = ctx.loader::<Authors>()?;
            let id = ctx.parent_field::<i64>("id")?;
            Ok(async move { Ok(loader.load(id % 2).await?.unwrap_or(Value::Null)) })
        })
        .build()
        .unwrap()
}

fn posts(ids: &[i64]) -> Value {
    Value::List(ids.iter().map(|&id| post(id)).collect())
}

#[test]
fn every_event_gets_fresh_dataloaders() {
    let feed = Feed::default();
    let authors = Authors {
        batches: Arc::default(),
        names: Arc::default(),
    };
    let server = Server::builder()
        .sdl(SDL)
        .sdl("extend type Subscription { postsAdded: [Post!]! }")
        .query("hello", |_| Ok("world"))
        .mutation("bump", |_| Ok(1))
        .loader(authors.clone())
        .subscription("postAdded", |_| Ok(stream::iter(Vec::<Value>::new())))
        .subscription("ticks", |_| Ok(stream::iter(0..1_i64)))
        .subscription("postsAdded", {
            let feed = feed.clone();
            move |_| Ok(feed.subscribe())
        })
        .resolver("Post", "author", |ctx| {
            let loader = ctx.loader::<Authors>()?;
            let id = ctx.parent_field::<i64>("id")?;
            Ok(async move { Ok(loader.load(id % 2).await?.unwrap_or(Value::Null)) })
        })
        .build()
        .unwrap();
    let mut s = subscribe(
        &server,
        Request::new("subscription { postsAdded { id author { name } } }"),
    )
    .unwrap();
    feed.publish(&posts(&[1, 2, 3]));
    assert_eq!(
        next(&mut s).unwrap(),
        r#"{"data":{"postsAdded":[{"id":1,"author":{"name":"author 1"}},{"id":2,"author":{"name":"author 0"}},{"id":3,"author":{"name":"author 1"}}]}}"#
    );
    // The author is renamed between events: a fresh loader sees it.
    authors
        .names
        .lock()
        .unwrap()
        .insert(1, "renamed".to_owned());
    feed.publish(&posts(&[5]));
    assert_eq!(
        next(&mut s).unwrap(),
        r#"{"data":{"postsAdded":[{"id":5,"author":{"name":"renamed"}}]}}"#
    );
    // One batch per event (deduplicated within it), none served from cache.
    assert_eq!(*authors.batches.lock().unwrap(), vec![vec![0, 1], vec![1]]);
}

#[test]
fn concurrent_subscriptions_do_not_share_loaders_or_data() {
    let feed = Feed::default();
    let authors = Authors {
        batches: Arc::default(),
        names: Arc::default(),
    };
    let server = loader_server(&feed, &authors);
    let query = "subscription { postAdded { id author { name } } }";
    let mut a = subscribe(&server, Request::new(query).data(User("a"))).unwrap();
    let mut b = subscribe(&server, Request::new(query).data(User("b"))).unwrap();
    assert_eq!(feed.publish(&post(1)), 2);
    let expected = r#"{"data":{"postAdded":{"id":1,"author":{"name":"author 1"}}}}"#;
    assert_eq!(next(&mut a).unwrap(), expected);
    assert_eq!(next(&mut b).unwrap(), expected);
    // Each subscription's event loaded on its own.
    assert_eq!(authors.batches.lock().unwrap().len(), 2);
    drop(a);
    assert_eq!(feed.live(), 1);
    drop(b);
    assert_eq!(feed.live(), 0);
}

// ---------------------------------------------------------------------------
// Error mapping and masking
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct NotAllowed;

impl std::fmt::Display for NotAllowed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("not allowed")
    }
}

impl std::error::Error for NotAllowed {}

impl ToFieldError for NotAllowed {
    fn to_field_error(&self) -> artemis_server::FieldError {
        artemis_server::FieldError::new("You may not subscribe")
            .with_extension("code", Value::from("FORBIDDEN"))
    }
}

#[derive(Debug)]
struct DbDown;

impl std::fmt::Display for DbDown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("connection refused at 10.0.0.1")
    }
}

impl std::error::Error for DbDown {}

#[test]
fn subscribe_time_errors_are_mapped_and_masked() {
    let server = base()
        .map_error_impl::<NotAllowed>()
        .subscription("postAdded", |_| {
            Err::<stream::Iter<std::vec::IntoIter<Value>>, _>(Error::internal(NotAllowed))
        })
        .subscription("ticks", |_| {
            Err::<stream::Iter<std::ops::Range<i64>>, _>(Error::internal(DbDown))
        })
        .build()
        .unwrap();
    let err = subscribe(&server, Request::new("subscription { postAdded { id } }")).unwrap_err();
    assert_eq!(
        err.to_json_string(),
        r#"{"errors":[{"message":"You may not subscribe","locations":[{"line":1,"column":16}],"path":["postAdded"],"extensions":{"code":"FORBIDDEN"}}]}"#
    );
    let err = subscribe(&server, Request::new("subscription { ticks(count: 1) }")).unwrap_err();
    assert_eq!(
        err.errors[0].message,
        artemis_server::INTERNAL_ERROR_MESSAGE
    );
    assert!(!err.to_json_string().contains("10.0.0.1"));
}

#[test]
fn per_event_errors_are_mapped_and_masked() {
    let feed = Feed::default();
    let server = base()
        .map_error_impl::<NotAllowed>()
        .subscription("postAdded", {
            let feed = feed.clone();
            move |_| Ok(feed.subscribe())
        })
        .subscription("ticks", |_| Ok(stream::iter(0..3_i64)))
        .subscription_event("ticks", |ctx| match ctx.parent_value().as_i64() {
            Some(1) => Err(Error::internal(DbDown)),
            Some(2) => Err(Error::internal(NotAllowed)),
            n => Ok(n.unwrap_or_default()),
        })
        .build()
        .unwrap();
    // Event resolver errors: field errors of that event, mapped or masked.
    let mut s = subscribe(&server, Request::new("subscription { ticks(count: 3) }")).unwrap();
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"ticks":0}}"#);
    let masked = next(&mut s).unwrap();
    assert!(
        masked.contains(artemis_server::INTERNAL_ERROR_MESSAGE),
        "{masked}"
    );
    assert!(!masked.contains("10.0.0.1"));
    assert!(masked.contains(r#""data":null"#), "{masked}");
    let mapped = next(&mut s).unwrap();
    assert!(mapped.contains("FORBIDDEN"), "{mapped}");
    assert_eq!(next(&mut s), None);

    // Source errors end the stream with a mapped (or masked) error.
    let mut s = subscribe(&server, Request::new("subscription { postAdded { id } }")).unwrap();
    feed.publish(&post(1));
    feed.push(|| Err(Error::internal(DbDown)));
    feed.publish(&post(2));
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"postAdded":{"id":1}}}"#);
    assert_eq!(
        next(&mut s).unwrap(),
        format!(
            r#"{{"errors":[{{"message":"{}","locations":[{{"line":1,"column":16}}],"path":["postAdded"],"extensions":{{"code":"INTERNAL_SERVER_ERROR"}}}}]}}"#,
            artemis_server::INTERNAL_ERROR_MESSAGE
        )
    );
    assert_eq!(next(&mut s), None);
    assert_eq!(feed.live(), 0);
}

// ---------------------------------------------------------------------------
// execute vs subscribe
// ---------------------------------------------------------------------------

#[test]
fn execute_and_subscribe_for_each_operation_type() {
    let feed = Feed::default();
    let server = server(&feed);
    let runtime = rt();

    // execute: queries and mutations run; a subscription is a request error
    // and does not subscribe.
    let r = runtime.block_on(server.execute(Request::new("{ hello }")));
    assert_eq!(r.to_json_string(), r#"{"data":{"hello":"world"}}"#);
    let r = runtime.block_on(server.execute(Request::new("mutation { bump }")));
    assert_eq!(r.to_json_string(), r#"{"data":{"bump":1}}"#);
    let r = runtime.block_on(server.execute(Request::new("subscription { postAdded { id } }")));
    assert!(r.data.is_none());
    assert_eq!(r.errors[0].message, SUBSCRIPTION_NEEDS_STREAM_MESSAGE);
    assert_eq!(feed.live(), 0, "execute never subscribes");

    // subscribe: queries and mutations yield their one response.
    let mut s = subscribe(&server, Request::new("{ hello }")).unwrap();
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"hello":"world"}}"#);
    assert_eq!(next(&mut s), None);
    let mut s = subscribe(&server, Request::new("mutation { bump }")).unwrap();
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"bump":1}}"#);
    assert_eq!(next(&mut s), None);
    // Request errors are `Err` whatever the operation.
    assert!(subscribe(&server, Request::new("{ nope }")).is_err());
    assert!(subscribe(&server, Request::new("subscription { nope }")).is_err());
    assert!(
        subscribe(
            &server,
            Request::new("subscription { postAdded { id } ticks(count: 1) }")
        )
        .is_err()
    );
}

#[test]
fn the_response_stream_is_static_and_outlives_the_server_handle() {
    fn assert_static_send<T: Send + 'static>(_: &T) {}
    let feed = Feed::default();
    let server = server(&feed);
    let mut s = subscribe(&server, Request::new("subscription { ticks(count: 1) }")).unwrap();
    drop(server);
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"ticks":0}}"#);
    assert_static_send(&s);
}

// ---------------------------------------------------------------------------
// Directives and federation
// ---------------------------------------------------------------------------

struct Upper;

impl artemis_server::DirectiveWiring for Upper {
    fn wire_field(
        &self,
        _site: &artemis_server::DirectiveSite<'_>,
        resolver: Arc<dyn artemis_core::FieldResolver>,
    ) -> Result<Arc<dyn artemis_core::FieldResolver>, String> {
        Ok(Arc::new(artemis_server::MapResult::new(resolver, |r| {
            r.map(|v| match v {
                Value::String(s) => Value::String(s.to_uppercase()),
                other => other,
            })
        })))
    }
}

#[test]
fn directive_wirings_wrap_the_event_value() {
    let server = Server::builder()
        .sdl(
            "directive @upper on FIELD_DEFINITION type Query { a: Int } type Subscription { shout: String @upper }",
        )
        .query("a", |_| Ok(1))
        .directive("upper", Upper)
        .subscription("shout", |_| Ok(stream::iter(["hey"])))
        .build()
        .unwrap();
    let mut s = subscribe(&server, Request::new("subscription { shout }")).unwrap();
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"shout":"HEY"}}"#);
}

#[test]
fn subscriptions_on_a_federation_subgraph() {
    let feed = Feed::default();
    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { post(id: Int!): Post }
            type Post @key(fields: "id") { id: Int! title: String }
            type Subscription { postAdded: Post! }
            "#,
        )
        .query("post", |ctx| Ok(post(ctx.arg("id")?)))
        .entity("Post", |_ctx, representation| {
            let id = representation
                .get("id")
                .and_then(Value::as_i64)
                .unwrap_or_default();
            Ok(Some(post(id)))
        })
        .subscription("postAdded", {
            let feed = feed.clone();
            move |_| Ok(feed.subscribe())
        })
        .build()
        .expect("subgraph with a subscription");
    assert!(server.is_federated());
    assert!(server.service_sdl().unwrap().contains("type Subscription"));

    let mut s = subscribe(
        &server,
        Request::new("subscription { postAdded { id title __typename } }"),
    )
    .unwrap();
    feed.publish(&post(3));
    assert_eq!(
        next(&mut s).unwrap(),
        r#"{"data":{"postAdded":{"id":3,"title":"Post 3","__typename":"Post"}}}"#
    );

    // `_entities` is unaffected.
    let r = rt().block_on(server.execute(Request::new(
        r#"{ _entities(representations: [{ __typename: "Post", id: 4 }]) { ... on Post { title } } }"#,
    )));
    assert_eq!(
        r.to_json_string(),
        r#"{"data":{"_entities":[{"title":"Post 4"}]}}"#
    );
}

#[test]
fn subscription_errors_apply_fallback_and_transformers() {
    let origin_label = |origin: ErrorOrigin| match origin {
        ErrorOrigin::Public => "public",
        ErrorOrigin::Mapped => "mapped",
        ErrorOrigin::UnmappedInternal => "unmapped",
    };

    let feed = Feed::default();
    let server = base()
        .map_error_impl::<NotAllowed>()
        .fallback_error_mapper(|_| {
            FieldError::new("stream unavailable")
                .with_extension("errorType", Value::from("UNAVAILABLE"))
        })
        .transform_field_error(move |err, origin| {
            err.extensions
                .insert("origin".to_owned(), Value::from(origin_label(origin)));
        })
        .subscription("postAdded", {
            let feed = feed.clone();
            move |ctx| {
                if ctx.arg::<String>("prefix")? == "fail" {
                    Err(Error::internal(DbDown))
                } else {
                    Ok(feed.subscribe())
                }
            }
        })
        .subscription("ticks", |_| Ok(stream::iter(0..4_i64)))
        .subscription_event("ticks", |ctx| match ctx.parent_value().as_i64() {
            Some(0) => Err(Error::new("event public")),
            Some(1) => Err(Error::internal(NotAllowed)),
            Some(2) => Err(Error::internal(DbDown)),
            n => Ok(n.unwrap_or_default()),
        })
        .build()
        .unwrap();

    // Subscribe-time unmapped internal error.
    let err = subscribe(
        &server,
        Request::new(r#"subscription { postAdded(prefix: "fail") { id } }"#),
    )
    .unwrap_err();
    assert_eq!(err.errors.len(), 1);
    assert_eq!(err.errors[0].message, "stream unavailable");
    assert_eq!(
        err.errors[0].extensions.get("errorType"),
        Some(&Value::from("UNAVAILABLE"))
    );
    assert_eq!(
        err.errors[0].extensions.get("origin"),
        Some(&Value::from("unmapped"))
    );

    // Per-event errors across Public, Mapped, and UnmappedInternal origins.
    let mut s = subscribe(&server, Request::new("subscription { ticks(count: 4) }")).unwrap();
    let pub_ev = next(&mut s).unwrap();
    assert!(pub_ev.contains("event public"), "{pub_ev}");
    assert!(pub_ev.contains(r#""origin":"public""#), "{pub_ev}");

    let mapped_ev = next(&mut s).unwrap();
    assert!(mapped_ev.contains("You may not subscribe"), "{mapped_ev}");
    assert!(mapped_ev.contains(r#""origin":"mapped""#), "{mapped_ev}");

    let internal_ev = next(&mut s).unwrap();
    assert!(internal_ev.contains("stream unavailable"), "{internal_ev}");
    assert!(
        internal_ev.contains(r#""errorType":"UNAVAILABLE""#),
        "{internal_ev}"
    );
    assert!(
        internal_ev.contains(r#""origin":"unmapped""#),
        "{internal_ev}"
    );
    assert_eq!(next(&mut s).unwrap(), r#"{"data":{"ticks":3}}"#);
    assert_eq!(next(&mut s), None);

    // Source-stream Err item ends the stream with transformed fallback error.
    let mut s = subscribe(&server, Request::new("subscription { postAdded { id } }")).unwrap();
    feed.push(|| Err(Error::internal(DbDown)));
    let src_err = next(&mut s).unwrap();
    assert!(src_err.contains("stream unavailable"), "{src_err}");
    assert!(
        src_err.contains(r#""errorType":"UNAVAILABLE""#),
        "{src_err}"
    );
    assert!(src_err.contains(r#""origin":"unmapped""#), "{src_err}");
    assert!(!src_err.contains("10.0.0.1"), "{src_err}");
    assert_eq!(next(&mut s), None);
}
