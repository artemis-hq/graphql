//! Dataloader registration and per-request wiring: N+1 collapses into one
//! batch per level, and concurrent requests never share caches or
//! batches.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use crate::common::{data, run};
use artemis_core::RequestData;
use artemis_dataloader::{BatchLoader, DataLoader, LoaderConfig};
use artemis_server::{Error, Request, Server, Value};

/// Every batch a loader received, as `(tenant, sorted keys)`.
type BatchLog = Arc<Mutex<Vec<(&'static str, Vec<i64>)>>>;

/// The tenant a request belongs to (request data).
#[derive(Clone, Debug, PartialEq, Eq)]
struct Tenant(&'static str);

/// Records every batch it receives as `(tenant, keys)`.
#[derive(Clone)]
struct Recorder {
    tenant: &'static str,
    log: BatchLog,
}

impl Recorder {
    fn record(&self, keys: &[i64]) {
        let mut keys = keys.to_vec();
        keys.sort_unstable();
        self.log.lock().unwrap().push((self.tenant, keys));
    }
}

/// Post id -> author id (`id % 4`).
#[derive(Clone)]
struct PostAuthor(Recorder);

impl BatchLoader for PostAuthor {
    type Key = i64;
    type Value = i64;
    type Error = std::convert::Infallible;
    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
        self.0.record(keys);
        std::future::ready(Ok(keys.iter().map(|&k| (k, k % 4)).collect()))
    }
}

/// Author id -> author object.
#[derive(Clone)]
struct Authors(Recorder);

impl BatchLoader for Authors {
    type Key = i64;
    type Value = Value;
    type Error = std::convert::Infallible;
    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, Value>, Self::Error>> + Send {
        self.0.record(keys);
        let tenant = self.0.tenant;
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| {
                (
                    k,
                    Value::object([
                        ("id", Value::Int(k)),
                        ("name", Value::from(format!("{tenant}-author-{k}"))),
                    ]),
                )
            })
            .collect()))
    }
}

const SDL: &str = r"
    type Query { posts(count: Int!): [Post!]! }
    type Post { id: Int! author: Author! }
    type Author { id: Int! name: String! posts: [Post!]! }
";

struct Logs {
    posts: BatchLog,
    authors: BatchLog,
}

fn server() -> (Server, Logs) {
    let logs = Logs {
        posts: Arc::default(),
        authors: Arc::default(),
    };
    let (posts, authors) = (Arc::clone(&logs.posts), Arc::clone(&logs.authors));
    let tenant = |data: &RequestData| data.get::<Tenant>().map_or("none", |t| t.0);
    let server = Server::builder()
        .sdl(SDL)
        .loader_factory_with_data(move |data| {
            DataLoader::new(PostAuthor(Recorder {
                tenant: tenant(data),
                log: Arc::clone(&posts),
            }))
        })
        .loader_factory_with_data(move |data| {
            DataLoader::new(Authors(Recorder {
                tenant: tenant(data),
                log: Arc::clone(&authors),
            }))
        })
        .query("posts", |ctx| {
            let count: i64 = ctx.arg("count")?;
            Ok((0..count)
                .map(|id| Value::object([("id", Value::Int(id))]))
                .collect::<Vec<_>>())
        })
        .resolver("Post", "author", |ctx| {
            let posts = ctx.loader::<PostAuthor>()?;
            let authors = ctx.loader::<Authors>()?;
            let id = ctx.parent_field::<i64>("id")?;
            Ok(async move {
                let author_id = posts.load(id).await?.ok_or_else(|| Error::new("no post"))?;
                Ok(authors.load(author_id).await?.unwrap_or(Value::Null))
            })
        })
        .resolver("Author", "posts", |ctx| {
            let id: i64 = ctx.parent_field("id")?;
            Ok(vec![Value::object([("id", Value::Int(id + 100))])])
        })
        .build()
        .expect("builds");
    (server, logs)
}

#[test]
fn n_plus_one_collapses_into_one_batch_per_level() {
    let (server, logs) = server();
    let json = data(
        &server,
        Request::new("{ posts(count: 20) { id author { name posts { author { id } } } } }"),
    );
    assert!(
        json.starts_with(
            r#"{"posts":[{"id":0,"author":{"name":"none-author-0","posts":[{"author":{"id":0}}]}}"#
        ),
        "{json}"
    );

    // Level 1: one PostAuthor batch with all 20 posts, then one Authors
    // batch with the 4 distinct authors (deduplicated).
    // Level 2: the nested posts 100..103 → one PostAuthor batch; their
    // authors are already cached, so no further Authors batch.
    let posts = logs.posts.lock().unwrap().clone();
    let authors = logs.authors.lock().unwrap().clone();
    assert_eq!(
        posts,
        [
            ("none", (0..20).collect::<Vec<_>>()),
            ("none", vec![100, 101, 102, 103]),
        ]
    );
    assert_eq!(authors, [("none", vec![0, 1, 2, 3])]);
}

#[test]
fn each_request_gets_fresh_loaders() {
    let (server, logs) = server();
    data(
        &server,
        Request::new("{ posts(count: 3) { author { id } } }"),
    );
    data(
        &server,
        Request::new("{ posts(count: 3) { author { id } } }"),
    );
    // Nothing is cached across requests: both requests load everything.
    assert_eq!(
        logs.posts.lock().unwrap().clone(),
        [("none", vec![0, 1, 2]), ("none", vec![0, 1, 2])]
    );
}

#[test]
fn concurrent_requests_do_not_share_caches_or_batches() {
    let (server, logs) = server();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .unwrap();
    let tenants = ["a", "b", "c", "d", "e", "f", "g", "h"];
    let responses = rt.block_on(async {
        // Interleaved on one task ...
        let (a, b) = tokio::join!(
            server
                .execute(Request::new("{ posts(count: 8) { author { name } } }").data(Tenant("x"))),
            server
                .execute(Request::new("{ posts(count: 8) { author { name } } }").data(Tenant("y"))),
        );
        let mut out = vec![("x", a), ("y", b)];
        // ... and in parallel on worker threads.
        let handles: Vec<_> = tenants
            .iter()
            .map(|&t| {
                let server = server.clone();
                tokio::spawn(async move {
                    let r = server
                        .execute(
                            Request::new("{ posts(count: 8) { author { name } } }").data(Tenant(t)),
                        )
                        .await;
                    (t, r)
                })
            })
            .collect();
        for h in handles {
            out.push(h.await.unwrap());
        }
        out
    });

    for (tenant, response) in &responses {
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        let json = response.data.as_ref().unwrap().to_json_string();
        // Every author a request sees was loaded by its own loader.
        assert_eq!(
            json.matches(&format!("\"{tenant}-author-")).count(),
            8,
            "{tenant}: {json}"
        );
    }
    // One PostAuthor batch and one Authors batch per request, each holding
    // only that request's keys.
    let posts = logs.posts.lock().unwrap().clone();
    let authors = logs.authors.lock().unwrap().clone();
    assert_eq!(posts.len(), responses.len(), "{posts:?}");
    assert_eq!(authors.len(), responses.len(), "{authors:?}");
    for (tenant, _) in &responses {
        assert!(posts.contains(&(tenant, (0..8).collect())), "{posts:?}");
        assert!(authors.contains(&(tenant, vec![0, 1, 2, 3])), "{authors:?}");
    }
}

#[test]
fn loader_configuration_and_named_loaders() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let recorder = Recorder {
        tenant: "cfg",
        log: Arc::clone(&log),
    };
    let server = Server::builder()
        .sdl("type Query { authors(ids: [Int!]!): [String] }")
        .loader_with_config(
            Authors(recorder.clone()),
            LoaderConfig::new().max_batch_size(2),
        )
        .loader_factory_named("other", move || DataLoader::new(Authors(recorder.clone())))
        .query("authors", |ctx| {
            let main = ctx.loader::<Authors>()?;
            let other = ctx.loader_named::<Authors>("other")?;
            let ids = ctx.arg::<Vec<i64>>("ids")?;
            Ok(async move {
                let values = main.load_many_ordered(ids.clone()).await?;
                let again = other.load_many_ordered(ids).await?;
                assert_eq!(values, again);
                Ok(values
                    .into_iter()
                    .map(|v| v.and_then(|v| v.as_object()?.get("name").cloned()))
                    .collect::<Vec<_>>())
            })
        })
        .build()
        .unwrap();
    assert_eq!(
        data(&server, Request::new("{ authors(ids: [1, 2, 3]) }")),
        r#"{"authors":["cfg-author-1","cfg-author-2","cfg-author-3"]}"#
    );
    // max_batch_size = 2 splits the first loader's batch; the named loader
    // has the default config and loads in one batch.
    let batches = log.lock().unwrap().clone();
    assert_eq!(batches.len(), 3, "{batches:?}");
    assert!(batches.contains(&("cfg", vec![1, 2, 3])));
}

#[test]
fn unregistered_loaders_are_internal_errors() {
    let server = Server::builder()
        .sdl("type Query { a: Int }")
        .expose_internal_errors(true)
        .query("a", |ctx| {
            let loader = ctx.loader::<PostAuthor>()?;
            Ok(async move { Ok(loader.load(1).await?) })
        })
        .build()
        .unwrap();
    let response = run(&server, Request::new("{ a }"));
    assert!(
        response.errors[0].message.contains("PostAuthor"),
        "{:?}",
        response.errors
    );
}

#[test]
fn single_loader_rejects_wrong_type_without_invoking_factory() {
    let created = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let created_in_factory = Arc::clone(&created);
    let log = Arc::new(Mutex::new(Vec::new()));
    let recorder = Recorder {
        tenant: "single",
        log: Arc::clone(&log),
    };
    let server = Server::builder()
        .sdl("type Query { wrong: Int ok: String noop: Boolean! }")
        .expose_internal_errors(true)
        .loader_factory(move || {
            created_in_factory.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            DataLoader::new(Authors(recorder.clone()))
        })
        .query("wrong", |ctx| {
            let loader = ctx.loader::<PostAuthor>()?;
            Ok(async move { Ok(loader.load(1).await?) })
        })
        .query("ok", |ctx| {
            let loader = ctx.loader::<Authors>()?;
            Ok(async move {
                Ok(loader
                    .load(1)
                    .await?
                    .and_then(|v| v.as_object()?.get("name").cloned()))
            })
        })
        .query("noop", |_| Ok(true))
        .build()
        .unwrap();

    // Non-loader requests recycle the untouched scope without invoking the factory.
    assert_eq!(data(&server, Request::new("{ noop }")), r#"{"noop":true}"#);
    assert_eq!(data(&server, Request::new("{ noop }")), r#"{"noop":true}"#);
    assert_eq!(created.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Requesting an unregistered loader on a single-loader server fails without
    // initializing the registered loader.
    let resp = run(&server, Request::new("{ wrong }"));
    assert!(resp.errors[0].message.contains("PostAuthor"));
    assert_eq!(created.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Requesting the registered loader initializes it once per request.
    assert_eq!(
        data(&server, Request::new("{ ok }")),
        r#"{"ok":"single-author-1"}"#
    );
    assert_eq!(created.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn nested_execute_and_interleaved_unused_scopes_stay_isolated() {
    let (inner_server, inner_logs) = server();
    let (outer_server, outer_logs) = server();
    let inner = Arc::new(inner_server);
    let outer = Arc::new(outer_server);

    let wrapper = Server::builder()
        .sdl("type Query { nested: String! }")
        .query("nested", move |_| {
            let outer = Arc::clone(&outer);
            let inner = Arc::clone(&inner);
            async move {
                let (a, b) = tokio::join!(
                    outer.execute(
                        Request::new("{ posts(count: 2) { author { name } } }").data(Tenant("out"))
                    ),
                    inner.execute(
                        Request::new("{ posts(count: 2) { author { name } } }").data(Tenant("in"))
                    ),
                );
                assert!(a.errors.is_empty(), "{:?}", a.errors);
                assert!(b.errors.is_empty(), "{:?}", b.errors);
                Ok(format!(
                    "{}|{}",
                    a.data.unwrap().to_json_string(),
                    b.data.unwrap().to_json_string()
                ))
            }
        })
        .build()
        .unwrap();

    let out = data(&wrapper, Request::new("{ nested }"));
    assert!(
        out.contains("out-author-0") && out.contains("in-author-0"),
        "{out}"
    );
    assert_eq!(
        outer_logs.authors.lock().unwrap().as_slice(),
        &[("out", vec![0, 1])]
    );
    assert_eq!(
        inner_logs.authors.lock().unwrap().as_slice(),
        &[("in", vec![0, 1])]
    );
}
