//! The incremental fast paths of PR #42 against the general incremental
//! executor (`artemis_core::incremental::__private::IncrementalPathProbe`)
//! through the server: identical payloads (with error mapping and masking
//! in every payload), the same dataloader dispatch waves (deferred and
//! streamed loads batched the same way, I-6 with ready streams), and the
//! request scope (loaders included) released once the response stream is
//! finished or dropped at any point, on both paths.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};

use artemis_core::incremental::__private::{FastPath, IncrementalPathProbe};
use artemis_dataloader::BatchLoader;
use artemis_server::stream;
use artemis_server::{Error, Request, Server, Value};

const SDL: &str = r"
    type Query { user(id: Int!): User numbers(to: Int!): [Int!]! secret: String broken: [Int] plain: String n: Int ints: [Int!] }
    type User { id: Int! name: String! bio: String friends: [User!]! tags: [String] }
";

/// Counts waves; `live` counts loaders alive (one per request scope).
struct BioLoader {
    calls: Arc<AtomicUsize>,
    keys: Arc<std::sync::Mutex<Vec<Vec<i64>>>>,
    live: Arc<AtomicIsize>,
}

impl Drop for BioLoader {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
    }
}

impl BatchLoader for BioLoader {
    type Key = i64;
    type Value = String;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, String>, String>> + Send {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut sorted = keys.to_vec();
        sorted.sort_unstable();
        self.keys.lock().unwrap().push(sorted);
        std::future::ready(Ok(keys.iter().map(|k| (*k, format!("bio {k}"))).collect()))
    }
}

fn user(id: i64) -> Value {
    Value::object([
        ("id", Value::Int(id)),
        ("name", Value::String(format!("user {id}"))),
        (
            "tags",
            Value::List(vec![Value::String("t".into()), Value::Int(3)]),
        ),
    ])
}

#[derive(Default, Clone)]
struct Counters {
    calls: Arc<AtomicUsize>,
    keys: Arc<std::sync::Mutex<Vec<Vec<i64>>>>,
    live: Arc<AtomicIsize>,
}

fn server(c: &Counters) -> Server {
    let c = c.clone();
    Server::builder()
        .sdl(SDL)
        .incremental_delivery(true)
        .loader_factory(move || {
            c.live.fetch_add(1, Ordering::SeqCst);
            artemis_dataloader::DataLoader::new(BioLoader {
                calls: Arc::clone(&c.calls),
                keys: Arc::clone(&c.keys),
                live: Arc::clone(&c.live),
            })
        })
        .query("user", |ctx| {
            let id: i64 = ctx.arg("id")?;
            Ok(user(id))
        })
        .query("numbers", |ctx| {
            let to: i64 = ctx.arg("to")?;
            Ok(stream::iter(1..=to))
        })
        .query("secret", |_| -> Result<Value, Error> {
            Err(Error::internal_message("database password is hunter2"))
        })
        .query("plain", |_| Ok(Value::String("p".into())))
        .query("n", |_| -> Result<Value, Error> {
            Ok(Value::String("not an int".into()))
        })
        .query("ints", |_| {
            Ok(Value::List(vec![Value::Int(1), Value::Null, Value::Int(3)]))
        })
        .query("broken", |_| {
            Ok(stream::iter(vec![
                Ok(Value::Int(1)),
                Err(Error::internal_message("stream backend exploded")),
            ]))
        })
        .resolver("User", "bio", |ctx| {
            let id = ctx
                .parent_value()
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64);
            let loader = ctx.loader::<BioLoader>()?;
            Ok(async move {
                loader
                    .load(id.unwrap_or_default())
                    .await
                    .map_err(Error::internal_message)
            })
        })
        .resolver("User", "friends", |ctx| {
            let id = ctx
                .parent_value()
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or_default();
            Ok(Value::List((1..=3).map(|i| user(id * 10 + i)).collect()))
        })
        .build()
        .unwrap()
}

use crate::common::rt;

#[derive(Debug, PartialEq)]
struct Run {
    payloads: Vec<String>,
    waves: Vec<Vec<i64>>,
    live_after: Vec<isize>,
    live_at_end: isize,
}

fn run(query: &str, force: bool, stop: Option<usize>) -> (Run, Arc<IncrementalPathProbe>) {
    let c = Counters::default();
    let server = server(&c);
    let probe = Arc::new(if force {
        IncrementalPathProbe::force_general()
    } else {
        IncrementalPathProbe::observe()
    });
    let request = Request::new(query).data_arc(Arc::clone(&probe));
    let (payloads, live_after) = rt().block_on(async {
        match server.execute_incremental(request).await {
            Err(r) => (vec![r.to_json_string()], Vec::new()),
            Ok(mut stream) => {
                let mut out = Vec::new();
                let mut live = Vec::new();
                while stop.is_none_or(|n| out.len() < n) {
                    let Some(p) = stream.next().await else { break };
                    out.push(format!("{}\n    {:?}", p.to_json_string(), p));
                    live.push(c.live.load(Ordering::SeqCst));
                }
                (out, live)
            }
        }
    });
    let waves = c.keys.lock().unwrap().clone();
    (
        Run {
            payloads,
            waves,
            live_after,
            live_at_end: c.live.load(Ordering::SeqCst),
        },
        probe,
    )
}

const QUERIES: &[&str] = &[
    "{ user(id: 1) { name ... @defer { bio friends { name ... @defer { bio } } } } }",
    "{ user(id: 2) { name ... @defer { bio } } numbers(to: 3) @stream(initialCount: 1) }",
    "{ user(id: 1) { id } ... @defer { secret } broken @stream }",
    "{ plain ... @defer { secret } }",
    "{ plain ... @defer { n } }",
    "{ plain ... @defer { plain } ... @defer { secret n } }",
    "{ ints @stream(initialCount: 0) plain }",
    "{ ints @stream(initialCount: 5) plain }",
    "{ user(id: 3) { tags @stream(initialCount: 1) friends @stream(initialCount: 1) { id ... @defer { bio } } } }",
    "{ user(id: 4) { friends @stream { bio name } } }",
    "{ user(id: 5) { ... @defer { friends { bio } } ... @defer { bio } } numbers(to: 4) @stream }",
    "{ numbers(to: 2) @stream(initialCount: 2) user(id: 6) { ... @defer { bio } } }",
    "{ broken @stream(initialCount: 1) ... @defer { plain } }",
    "{ user(id: 7) { id ... @defer { name tags } } }",
    "{ user(id: 8) { friends { id ... @defer { name } } } }",
];

#[test]
fn server_responses_waves_and_scopes_are_identical_on_both_paths() {
    let mut taken = [0usize; 6];
    for q in QUERIES {
        let (fast, probe) = run(q, false, None);
        let (general, general_probe) = run(q, true, None);
        assert_eq!(general_probe.any_taken(), 0);
        assert_eq!(fast, general, "{q}");
        assert_eq!(
            fast.live_at_end, 0,
            "{q}: the request scope outlived the stream"
        );
        let all = fast.payloads.join("\n");
        assert!(
            !all.contains("hunter2") && !all.contains("exploded"),
            "{all}"
        );
        for (i, p) in [
            FastPath::CompiledItems,
            FastPath::InlineStreamBatch,
            FastPath::LeafItems,
            FastPath::InlineGroup,
            FastPath::SingleLeafGroup,
            FastPath::BorrowedParent,
        ]
        .into_iter()
        .enumerate()
        {
            taken[i] += probe.taken(p);
        }
        for stop in 0..fast.payloads.len() {
            let (f, _) = run(q, false, Some(stop));
            let (g, _) = run(q, true, Some(stop));
            assert_eq!(f, g, "{q} stopped after {stop}");
            assert_eq!(
                f.live_at_end, 0,
                "{q} stopped after {stop}: the request scope outlived the stream"
            );
        }
    }
    // Every fast path is exercised through the server.
    assert!(taken.iter().all(|n| *n > 0), "{taken:?}");
}

/// The masked error of a deferred single-leaf resolver (which the fast path
/// runs without a unit) carries the same mapped message on both paths.
#[test]
fn single_leaf_groups_map_and_mask_errors() {
    let (fast, probe) = run("{ plain ... @defer { secret } }", false, None);
    assert_eq!(probe.taken(FastPath::SingleLeafGroup), 1);
    assert!(
        fast.payloads[1]
            .contains(r#""data":{"secret":null},"errors":[{"message":"Internal server error""#),
        "{:?}",
        fast.payloads
    );
}
