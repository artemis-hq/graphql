//! `_entities` items whose non-null field resolves to null while other
//! fields of the entity are still pending: the item becomes null with one
//! error, the pending siblings' futures and item streams are dropped, and
//! the response does not depend on the layout of the entity object the
//! resolver returned (that layout picked the executor path that panicked
//! with `index out of bounds` before the fix).

use crate::common;

use artemis_test::block_on;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::task::{Context, Poll};

use artemis_core::incremental::item_stream;
use artemis_core::{
    ExecutionRequest, ExecutionResponse, FieldError, Instrumentation, Stream, Value, execute,
    execute_incremental,
};
use artemis_federation::{Subgraph, SubgraphBuilder};
use common::{reps, v};

const SDL: &str = r#"
extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])

type Query { ping: Boolean }

type E @key(fields: "id") {
  id: ID!
  nn: String!
  a: String
  b: String
  list: [Int]
  plain: String
}
"#;

/// Counts live futures and streams.
#[derive(Clone, Default)]
struct Live(Arc<AtomicIsize>);

struct Guard(Arc<AtomicIsize>);

impl Live {
    fn guard(&self) -> Guard {
        self.0.fetch_add(1, Ordering::SeqCst);
        Guard(Arc::clone(&self.0))
    }

    fn get(&self) -> isize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Pending `n` times, then ready.
struct Yield {
    n: usize,
    _live: Guard,
}

impl std::future::Future for Yield {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.n == 0 {
            Poll::Ready(())
        } else {
            self.n -= 1;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

/// Items, each after a pending poll.
struct ItemSource {
    items: Vec<i64>,
    ready: bool,
    _live: Guard,
}

impl Stream for ItemSource {
    type Item = Result<Value, FieldError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.ready {
            self.ready = false;
            if self.items.is_empty() {
                return Poll::Ready(None);
            }
            let item = self.items.remove(0);
            Poll::Ready(Some(Ok(Value::Int(item))))
        } else {
            self.ready = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

/// `in_place`: the entity resolver returns exactly the selected keys, in
/// selection order (`nn` null, `plain` a string, the others null as their
/// resolvers ignore them); otherwise an object with other keys.
fn subgraph(live: &Live, in_place: Option<Vec<String>>) -> Subgraph {
    let (la, lb, ll) = (live.clone(), live.clone(), live.clone());
    SubgraphBuilder::new()
        .add_sdl(SDL)
        .map_schema_builder(move |b| {
            b.incremental_delivery(true)
                .sync_list_stream("E", "list", move |_| {
                    Ok(item_stream(ItemSource {
                        items: vec![1, 2],
                        ready: false,
                        _live: ll.guard(),
                    }))
                })
        })
        .async_resolver("E", "a", move |_| {
            let y = Yield {
                n: 1,
                _live: la.guard(),
            };
            async move {
                y.await;
                Ok(Value::from("a"))
            }
        })
        .async_resolver("E", "b", move |_| {
            let y = Yield {
                n: 3,
                _live: lb.guard(),
            };
            async move {
                y.await;
                Ok(Value::from("b"))
            }
        })
        .sync_entity_resolver("E", move |_ctx, rep| {
            let id = rep.get("id").cloned().unwrap_or(Value::Null);
            Ok(if let Some(keys) = &in_place {
                Value::object(keys.iter().map(|k| {
                    let value = match k.as_str() {
                        "id" => id.clone(),
                        "plain" => Value::from("p"),
                        _ => Value::Null,
                    };
                    (k.as_str(), value)
                }))
            } else {
                Value::object([("id", id), ("other", Value::Int(1))])
            })
        })
        .build()
        .unwrap_or_else(|e| panic!("{e}"))
}

struct Noop;
impl Instrumentation for Noop {}

fn request(query: &str, instrumented: bool) -> ExecutionRequest {
    let Value::Object(vars) = v(&reps(r#"[{ __typename: "E", id: "1" }]"#)) else {
        unreachable!()
    };
    let mut req = ExecutionRequest::new(query).variables(vars);
    if instrumented {
        req = req.instrumentation(Arc::new(Noop));
    }
    req
}

fn json(r: &ExecutionResponse) -> String {
    r.to_json_string()
}

const SELECTIONS: [&str; 6] = [
    "nn a b list plain",
    "a nn b",
    "a b nn",
    "list a nn",
    "plain list b nn",
    "nn list",
];

#[test]
fn entity_with_a_null_non_null_field_and_pending_siblings() {
    for sel in SELECTIONS {
        let query = format!(
            "query($representations: [_Any!]!) {{ _entities(representations: $representations) {{ ... on E {{ {sel} }} }} }}"
        );
        let mut seen = Vec::new();
        let keys: Vec<String> = sel.split(' ').map(str::to_owned).collect();
        for in_place in [None, Some(keys)] {
            for instrumented in [false, true] {
                let live = Live::default();
                let sg = subgraph(&live, in_place.clone());
                let r = block_on(execute(sg.schema(), request(&query, instrumented)));
                assert_eq!(live.get(), 0, "{sel}: live futures at the end");
                seen.push(json(&r));

                // Dropped after the first poll: nothing survives.
                let live2 = Live::default();
                let sg2 = subgraph(&live2, in_place.clone());
                let mut fut = Box::pin(execute(sg2.schema(), request(&query, instrumented)));
                let mut cx = Context::from_waker(std::task::Waker::noop());
                let _ = fut.as_mut().poll(&mut cx);
                drop(fut);
                assert_eq!(live2.get(), 0, "{sel}: live futures after a drop");
            }
        }
        let column = query.find(" nn").map(|i| i + 2).unwrap();
        let expected = format!(
            r#"{{"errors":[{{"message":"Cannot return null for non-nullable field E.nn.","locations":[{{"line":1,"column":{column}}}],"path":["_entities",0,"nn"]}}],"data":{{"_entities":[null]}}}}"#
        );
        for got in seen {
            assert_eq!(got, expected, "{sel}");
        }
    }
}

#[test]
fn entity_under_defer() {
    for sel in SELECTIONS {
        let query = format!(
            "query($representations: [_Any!]!) {{ _entities(representations: $representations) {{ ... on E {{ id ... @defer {{ {sel} }} }} }} }}"
        );
        let mut seen = Vec::new();
        let keys: Vec<String> = std::iter::once("id")
            .chain(sel.split(' '))
            .map(str::to_owned)
            .collect();
        for in_place in [None, Some(keys)] {
            for instrumented in [false, true] {
                let live = Live::default();
                let sg = subgraph(&live, in_place.clone());
                let payloads = block_on(async {
                    let mut out = Vec::new();
                    match execute_incremental(sg.schema(), request(&query, instrumented)).await {
                        Ok(mut stream) => {
                            while let Some(p) =
                                std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await
                            {
                                out.push(json(&p));
                            }
                        }
                        Err(r) => out.push(json(&r)),
                    }
                    out
                });
                assert_eq!(live.get(), 0, "{sel}: live futures at the end");
                let errors: usize = payloads
                    .iter()
                    .map(|p| p.matches("\"message\"").count())
                    .sum();
                assert_eq!(errors, 1, "{sel}: {payloads:#?}");
                assert!(
                    payloads
                        .iter()
                        .any(|p| p.contains(r#""path":["_entities",0,"nn"]"#)),
                    "{sel}: {payloads:#?}"
                );
                seen.push(payloads);
            }
        }
        assert!(seen.windows(2).all(|w| w[0] == w[1]), "{sel}: {seen:#?}");
    }
}
