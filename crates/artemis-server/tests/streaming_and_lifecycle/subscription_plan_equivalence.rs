//! The compiled subscription plan through the server: every server feature
//! that touches an event's completion (custom scalars with the error policy,
//! directive wirings, dataloaders and their per-event scope, request
//! extensions, federation subgraphs, instrumentation) either runs
//! identically on the compiled plan or makes `subscribe` use the general
//! executor. Each request runs twice, once forced through the executor (the
//! test-support `SubscriptionPlanProbe`), and the responses must be
//! identical.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use artemis_core::FieldError;
use artemis_core::subscription::__private::SubscriptionPlanProbe;
use artemis_dataloader::{BatchLoader, DataLoader, LoadFuture};
use artemis_server::stream::{self, Stream};
use artemis_server::{Error, OrderedMap, Request, Server, Value};

use crate::common::rt;

#[derive(Clone)]
struct Names;

impl BatchLoader for Names {
    type Key = i64;
    type Value = Value;
    type Error = std::convert::Infallible;
    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, Value>, Self::Error>> + Send {
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| (k, Value::from(format!("name {k}"))))
            .collect()))
    }
}

/// Upper-cases a field's string value.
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

fn money_serialize(v: &Value) -> Result<Value, Error> {
    let cents = v
        .as_i64()
        .ok_or_else(|| Error::internal_message("Money must be resolved as cents"))?;
    Ok(Value::String(format!("{}.{:02}", cents / 100, cents % 100)))
}

const SDL: &str = r"
    directive @upper on FIELD_DEFINITION
    scalar Money
    type Query { hello: String }
    type Post { id: Int! title: String loud: String @upper price: Money prices: [Money!] tags: [String] }
    type Subscription {
        postAdded: Post!
        maybePost: Post
        price: Money
    }
";

fn events() -> Vec<Value> {
    let post = |id: i64, price: Value| {
        Value::object([
            ("id", Value::Int(id)),
            ("title", Value::from(format!("post {id}"))),
            ("loud", Value::from("quiet")),
            ("price", price),
            ("prices", Value::List(vec![Value::Int(1), Value::Int(250)])),
            ("tags", Value::List(vec![Value::from("a"), Value::Null])),
            ("secret", Value::from("not selected")),
        ])
    };
    vec![
        post(1, Value::Int(1234)),
        post(2, Value::from("not cents")),
        Value::object([("id", Value::Null), ("price", Value::Int(1))]),
        Value::object([("prices", Value::List(vec![Value::Null, Value::from("x")]))]),
        Value::Null,
        Value::from("wrong shape"),
    ]
}

fn server(
    loaders: bool,
    extra: impl FnOnce(artemis_server::ServerBuilder) -> artemis_server::ServerBuilder,
) -> Server {
    let mut builder = Server::builder()
        .sdl(SDL)
        .query("hello", |_| Ok("world"))
        .scalar("Money", money_serialize, |v: &Value| Ok(v.clone()))
        .directive("upper", Upper)
        .subscription("postAdded", |_| Ok(stream::iter(events())))
        .subscription("maybePost", |_| Ok(stream::iter(events())))
        .subscription("price", |_| {
            Ok(stream::iter(vec![
                Value::Int(5),
                Value::from("x"),
                Value::Null,
                Value::Float(1.5),
            ]))
        });
    if loaders {
        builder = builder.loader(Names);
    }
    extra(builder).build().expect("server")
}

fn run(
    server: &Server,
    request: impl Fn() -> Request,
    force_dynamic: bool,
) -> (Option<bool>, Result<Vec<String>, String>) {
    let probe = Arc::new(if force_dynamic {
        SubscriptionPlanProbe::force_dynamic()
    } else {
        SubscriptionPlanProbe::observe()
    });
    let rt = rt();
    let result = rt.block_on(async {
        match server
            .subscribe(request().data_arc(Arc::clone(&probe)))
            .await
        {
            Ok(mut stream) => {
                let mut out = Vec::new();
                while let Some(r) = stream.next().await {
                    out.push(format!("{} {:?}", r.to_json_string(), r.errors));
                }
                Ok(out)
            }
            Err(r) => Err(r.to_json_string()),
        }
    });
    (probe.compiled(), result)
}

/// Both paths agree; returns whether the plan was compiled.
fn differential(server: &Server, request: impl Fn() -> Request) -> bool {
    let (compiled, fast) = run(server, &request, false);
    let (forced, slow) = run(server, &request, true);
    assert_eq!(forced, Some(false));
    assert_eq!(fast, slow, "compiled={compiled:?}");
    assert!(fast.as_ref().is_ok_and(|r| !r.is_empty()));
    compiled == Some(true)
}

#[test]
fn server_features_agree_on_both_paths() {
    for loaders in [false, true] {
        let server = server(loaders, |b| b);
        // Resolver-free selections compile, with or without loaders (their
        // per-event scope is resolver-only): the custom scalar and its
        // error mapping and masking run inline.
        for query in [
            "subscription { postAdded { id title price prices tags } }",
            "subscription { maybePost { id price __typename } }",
            "subscription { p: postAdded { ... on Post { price } id } }",
            "subscription { price }",
        ] {
            assert!(
                differential(&server, || Request::new(query)),
                "{query} should compile (loaders: {loaders})"
            );
        }
        // Request extensions put a request scope in the data.
        let mut ext = OrderedMap::new();
        ext.insert("trace".to_owned(), Value::Boolean(true));
        assert!(differential(&server, || Request::new(
            "subscription { postAdded { id price } }"
        )
        .extensions(ext.clone())));
        // A directive wiring wraps `Post.loud`: the executor runs it.
        assert!(!differential(&server, || Request::new(
            "subscription { postAdded { id loud } }"
        )));
    }
}

#[test]
fn masked_scalar_errors_are_identical() {
    let server = server(false, |b| b);
    let (compiled, out) = run(
        &server,
        || Request::new("subscription { postAdded { price } }"),
        false,
    );
    assert_eq!(compiled, Some(true));
    let out = out.unwrap();
    assert!(
        out[1].contains(artemis_server::INTERNAL_ERROR_MESSAGE),
        "{}",
        out[1]
    );
    assert!(!out[1].contains("cents"), "masked: {}", out[1]);
}

#[test]
fn field_resolvers_and_instrumentation_use_the_executor() {
    // A nested field resolver.
    let server = server(true, |b| {
        b.resolver("Post", "title", |ctx| {
            let loader = ctx.loader::<Names>()?;
            let id = ctx.parent_field::<i64>("id")?;
            Ok(async move { Ok(loader.load(id).await?.unwrap_or(Value::Null)) })
        })
    });
    assert!(!differential(&server, || Request::new(
        "subscription { postAdded { id title } }"
    )));
    // A selection without that field still compiles.
    assert!(differential(&server, || Request::new(
        "subscription { postAdded { id price } }"
    )));
    // Parse/validate-only instrumentations (such as the default document cache
    // and MaxDepthInstrumentation) keep compiled subscription plans active
    // while still enforcing their validation rules.
    let server_limits = server_with_limits();
    assert!(differential(&server_limits, || Request::new(
        "subscription { postAdded { id price } }"
    )));
    // Execute/field instrumentations (such as FieldTimingInstrumentation) force
    // the general executor so per-event and per-field hooks run.
    let server_timing = self::server(false, |b| {
        b.instrumentation(artemis_core::FieldTimingInstrumentation::new(false))
    });
    assert!(!differential(&server_timing, || Request::new(
        "subscription { postAdded { id price } }"
    )));
}

fn server_with_limits() -> Server {
    server(false, |b| {
        b.instrumentation(artemis_core::MaxDepthInstrumentation::new(5))
    })
}

#[test]
fn federation_subgraph_selections_compile() {
    let server = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { post(id: Int!): Post }
            type Post @key(fields: "id") { id: Int! title: String }
            type Subscription { postAdded: Post! }
            "#,
        )
        .query("post", |_| Ok(Value::Null))
        .entity("Post", |_ctx, _representation| Ok(None::<Value>))
        .subscription("postAdded", |_| {
            Ok(stream::iter(vec![
                Value::object([("id", Value::Int(1)), ("title", Value::from("t"))]),
                Value::object([("id", Value::from("x"))]),
            ]))
        })
        .build()
        .expect("subgraph");
    assert!(differential(&server, || Request::new(
        "subscription { postAdded { id title __typename } }"
    )));
}

// ---------------------------------------------------------------------------
// S-1 on both paths
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct Recorded {
    batches: Arc<Mutex<Vec<Vec<i64>>>>,
}

impl BatchLoader for Recorded {
    type Key = i64;
    type Value = Value;
    type Error = FieldError;
    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, Value>, FieldError>> + Send {
        self.batches.lock().unwrap().push(keys.to_vec());
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| {
                (
                    k,
                    Value::object([
                        ("n", Value::Int(k)),
                        ("label", Value::from(format!("name {k}"))),
                    ]),
                )
            })
            .collect()))
    }
}

/// A source that loads each event through a loader taken from the
/// subscribe resolver's `Ctx`.
struct LoadEach {
    loader: DataLoader<Recorded>,
    keys: VecDeque<i64>,
    pending: Option<LoadFuture<Value, FieldError>>,
}

impl Stream for LoadEach {
    type Item = Result<Value, FieldError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(load) = self.pending.as_mut() {
                let loaded = std::task::ready!(Pin::new(load).poll(cx));
                self.pending = None;
                return Poll::Ready(Some(loaded.map(|v| v.unwrap_or(Value::Null))));
            }
            let Some(key) = self.keys.pop_front() else {
                return Poll::Ready(None);
            };
            self.pending = Some(self.loader.load(key));
        }
    }
}

#[derive(Default)]
struct CountingWaker(AtomicUsize);

impl Wake for CountingWaker {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Poll as an executor would, failing on a lost wake-up.
fn next_or_stuck(stream: &mut artemis_server::ResponseStream) -> Option<String> {
    let counter = Arc::new(CountingWaker::default());
    let waker = Waker::from(Arc::clone(&counter));
    let mut cx = Context::from_waker(&waker);
    for _ in 0..100 {
        let before = counter.0.load(Ordering::SeqCst);
        match Pin::new(&mut *stream).poll_next(&mut cx) {
            Poll::Ready(r) => return r.map(|r| r.to_json_string()),
            Poll::Pending => assert!(
                counter.0.load(Ordering::SeqCst) > before,
                "stuck: Pending with nothing left to wake the task"
            ),
        }
    }
    panic!("no progress after 100 polls")
}

/// PR #33's S-1 (`NextResolves`) with PR #34's short-cuts: the subscribe
/// resolver takes a loader, so the lazy request scope is active
/// (`BatchDispatcher::is_active`) and stays the stream's dispatcher; the
/// source's loads are dispatched while the stream waits, whether the events
/// then run on the compiled plan (whose per-event scope is skipped as
/// resolver-only) or on the executor.
#[test]
fn source_loads_are_dispatched_on_both_paths() {
    for force_dynamic in [false, true] {
        let loader = Recorded::default();
        let server = Server::builder()
            .sdl("type Query { ok: Boolean } type Tick { n: Int! label: String } type Subscription { ticks: Tick! }")
            .query("ok", |_| Ok(true))
            .loader(loader.clone())
            .subscription("ticks", |ctx| {
                Ok(LoadEach {
                    loader: ctx.loader::<Recorded>()?,
                    keys: VecDeque::from([1, 2]),
                    pending: None,
                })
            })
            .build()
            .unwrap();
        let probe = Arc::new(if force_dynamic {
            SubscriptionPlanProbe::force_dynamic()
        } else {
            SubscriptionPlanProbe::observe()
        });
        let mut s = rt()
            .block_on(server.subscribe(
                Request::new("subscription { ticks { n label } }").data_arc(Arc::clone(&probe)),
            ))
            .unwrap();
        assert_eq!(probe.compiled(), Some(!force_dynamic));
        assert_eq!(
            next_or_stuck(&mut s).as_deref(),
            Some(r#"{"data":{"ticks":{"n":1,"label":"name 1"}}}"#)
        );
        assert_eq!(
            next_or_stuck(&mut s).as_deref(),
            Some(r#"{"data":{"ticks":{"n":2,"label":"name 2"}}}"#)
        );
        assert_eq!(next_or_stuck(&mut s), None);
        assert_eq!(*loader.batches.lock().unwrap(), vec![vec![1], vec![2]]);
    }
}

/// Rejects every field it wraps.
struct Guard;

impl artemis_server::DirectiveWiring for Guard {
    fn wire_field(
        &self,
        _site: &artemis_server::DirectiveSite<'_>,
        resolver: Arc<dyn artemis_core::FieldResolver>,
    ) -> Result<Arc<dyn artemis_core::FieldResolver>, String> {
        Ok(Arc::new(artemis_server::MapResult::new(resolver, |_| {
            Err(FieldError::new("forbidden"))
        })))
    }
}

/// An `OBJECT`-level directive wraps every field of its type, including
/// fields without a resolver (they get a `PropertyResolver`): a selection
/// reaching that type runs on the executor, and the guard applies.
#[test]
fn object_level_directives_use_the_executor() {
    let server = Server::builder()
        .sdl(
            "directive @guard on OBJECT type Query { a: Int } type Secret @guard { code: String } type Open { id: Int secret: Secret } type Subscription { open: Open }",
        )
        .query("a", |_| Ok(1))
        .directive("guard", Guard)
        .subscription("open", |_| {
            Ok(stream::iter(vec![Value::object([
                ("id", Value::Int(1)),
                ("secret", Value::object([("code", Value::from("42"))])),
            ])]))
        })
        .build()
        .unwrap();
    assert!(!differential(&server, || Request::new(
        "subscription { open { id secret { code } } }"
    )));
    let (_, out) = run(
        &server,
        || Request::new("subscription { open { id secret { code } } }"),
        false,
    );
    assert!(out.unwrap()[0].contains("forbidden"));
    assert!(differential(&server, || Request::new(
        "subscription { open { id } }"
    )));
}
