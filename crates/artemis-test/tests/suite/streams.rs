//! Subscriptions and incremental delivery through `TestStream`, the
//! payload merge, and their failure messages.

use crate::panic_message;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use artemis_server::stream::{self, Stream};
use artemis_server::{Server, Value};
use artemis_test::{ExpectedError, Tester, block_on, merge_incremental};

/// A source the test feeds by hand: deterministic, no timers.
/// Queued items, the waiting reader, ended.
type FeedState = (Vec<i64>, Option<Waker>, bool);

#[derive(Default, Clone)]
struct Feed(Arc<Mutex<FeedState>>);

impl Feed {
    fn push(&self, n: i64) {
        let mut s = self.0.lock().unwrap();
        s.0.push(n);
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }

    fn end(&self) {
        let mut s = self.0.lock().unwrap();
        s.2 = true;
        if let Some(w) = s.1.take() {
            w.wake();
        }
    }
}

struct FeedStream(Feed);

impl Stream for FeedStream {
    type Item = i64;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<i64>> {
        let mut s = (self.0).0.lock().unwrap();
        if !s.0.is_empty() {
            return Poll::Ready(Some(s.0.remove(0)));
        }
        if s.2 {
            return Poll::Ready(None);
        }
        s.1 = Some(cx.waker().clone());
        Poll::Pending
    }
}

fn tester(feed: &Feed) -> Tester {
    let feed = feed.clone();
    let server = Server::builder()
        .sdl(
            r"
            type Query { fast: String! slow: String! items(n: Int!): [Item!]! }
            type Item { id: Int! name: String! }
            type Subscription { count(to: Int!): Int! feed: Int! }
            ",
        )
        .incremental_delivery(true)
        .query("fast", |_| Ok("now"))
        .query("slow", |_| Ok("later"))
        .query("items", |ctx| {
            let n: i64 = ctx.arg("n")?;
            Ok(stream::iter((1..=n).map(|i| {
                Value::object([
                    ("id", Value::from(i)),
                    ("name", Value::from(format!("item {i}"))),
                ])
            })))
        })
        .subscription("count", |ctx| Ok(stream::iter(1..=ctx.arg::<i64>("to")?)))
        .subscription("feed", move |_| Ok(FeedStream(feed.clone())))
        .build()
        .expect("valid server");
    Tester::new(server)
}

#[test]
fn subscriptions_collect_and_take() {
    let t = tester(&Feed::default());
    block_on(async {
        let events = t
            .query("subscription { count(to: 3) }")
            .subscribe()
            .await
            .unwrap()
            .collect()
            .await;
        let counts: Vec<i64> = events.iter().map(|e| e.get("count")).collect();
        assert_eq!(counts, [1, 2, 3]);

        let mut s = t
            .query("subscription { count(to: 3) }")
            .subscribe()
            .await
            .unwrap();
        assert_eq!(s.take(2).await.len(), 2);
        assert_eq!(s.seen(), 2);
        s.close();
        assert!(s.is_finished());
        assert!(s.next().await.is_none());
    });
}

#[test]
fn a_fed_source_is_driven_deterministically() {
    let feed = Feed::default();
    let t = tester(&feed);
    let mut s = block_on(t.query("subscription { feed }").subscribe()).unwrap();
    // Nothing published: nothing ready, and the stream is still open.
    s.assert_nothing_ready();
    assert!(!s.is_finished());
    feed.push(1);
    feed.push(2);
    let ready = s.drain_ready();
    assert_eq!(ready.len(), 2);
    ready[1].assert_data(r#"{"feed":2}"#);
    assert!(s.next_ready().is_none());
    feed.push(3);
    feed.end();
    let rest = block_on(s.collect());
    assert_eq!(rest.len(), 1);
    rest[0].assert_data(r#"{"feed":3}"#);
}

#[test]
fn take_says_what_the_stream_yielded() {
    let t = tester(&Feed::default());
    let message = panic_message(|| {
        block_on(async {
            let mut s = t
                .query("subscription { count(to: 1) }")
                .subscribe()
                .await
                .unwrap();
            s.take(3).await;
        });
    });
    assert!(
        message.starts_with(
            "expected 3 more responses, the stream ended after 1 (at crates/artemis-test/tests/suite/streams.rs:",
        ),
        "{message}"
    );
    assert!(
        message.ends_with(":\n  [0] {\"data\":{\"count\":1}}\n"),
        "{message}"
    );
}

#[test]
fn subscription_request_errors() {
    let t = tester(&Feed::default());
    let err = block_on(t.query("subscription { count(to: true) }").subscribe()).unwrap_err();
    err.assert_request_error()
        .assert_error(ExpectedError::message_containing("Int cannot represent"));
}

#[test]
fn incremental_payloads_merge_into_the_executed_result() {
    let t = tester(&Feed::default());
    let query = r#"{ fast ... @defer(label: "d") { slow } items(n: 3) @stream(initialCount: 1) { id name } }"#;
    let incremental = block_on(async {
        t.query(query)
            .execute_incremental()
            .await
            .unwrap()
            .collect_incremental()
            .await
    });
    assert_eq!(
        incremental.payloads_to_json_strings()[0],
        r#"{"data":{"fast":"now","items":[{"id":1,"name":"item 1"}]},"pending":[{"id":"0","path":[],"label":"d"},{"id":"1","path":["items"]}],"hasNext":true}"#
    );
    assert!(incremental.payloads().len() > 1);
    assert!(incremental.payloads().last().unwrap().is_last());
    let executed = t.execute_blocking(query);
    // `execute` ignores the directives: same data, but the deferred field
    // is in selection order there and appended by the merge.
    incremental.merged().assert_ok();
    assert_eq!(incremental.merged().get::<String>("slow"), "later");
    assert_eq!(
        incremental.merged().get_value("items"),
        executed.get_value("items")
    );
    executed.assert_data(
        r#"{"fast":"now","slow":"later","items":[{"id":1,"name":"item 1"},{"id":2,"name":"item 2"},{"id":3,"name":"item 3"}]}"#,
    );

    // Without an active directive: one complete response.
    let single = block_on(async {
        t.query("{ fast }")
            .execute_incremental()
            .await
            .unwrap()
            .collect_incremental()
            .await
    });
    assert_eq!(single.payloads().len(), 1);
    single.merged().assert_data(r#"{"fast":"now"}"#);
}

fn decode(payloads: &[&str]) -> Vec<artemis_server::Response> {
    payloads
        .iter()
        .map(|p| artemis_test::decode::response_from_json(p).unwrap())
        .collect()
}

#[test]
fn merging_checks_the_protocol() {
    let cases: [(&[&str], &str); 6] = [
        (&[], "payload 0: there are no payloads"),
        (
            &[r#"{"pending":[],"hasNext":true}"#],
            "payload 0: the initial payload has no `data`",
        ),
        (
            &[r#"{"data":{},"pending":[{"id":"0","path":[]}],"hasNext":true}"#],
            "payload 0: the last payload has `hasNext: true`",
        ),
        (
            &[
                r#"{"data":{},"pending":[{"id":"0","path":[]}],"hasNext":true}"#,
                r#"{"incremental":[{"id":"1","data":{"a":1}}],"hasNext":false}"#,
            ],
            r#"payload 1: a deferred result refers to unknown id "1""#,
        ),
        (
            &[
                r#"{"data":{"a":null},"pending":[{"id":"0","path":["a"]}],"hasNext":true}"#,
                r#"{"incremental":[{"id":"0","items":[1]}],"completed":[{"id":"0"}],"hasNext":false}"#,
            ],
            r#"payload 1: streamed items for id "0" target `a`, which is null"#,
        ),
        (
            &[
                r#"{"data":{},"pending":[{"id":"0","path":[]}],"hasNext":true}"#,
                r#"{"hasNext":false}"#,
            ],
            "payload 1: ids never completed: 0",
        ),
    ];
    for (payloads, expected) in cases {
        let err = merge_incremental(&decode(payloads)).unwrap_err();
        assert_eq!(err.to_string(), expected);
    }
    // Errors from every part are collected in delivery order.
    let merged = merge_incremental(&decode(&[
        r#"{"errors":[{"message":"e0"}],"data":{"o":{}},"pending":[{"id":"0","path":["o"]}],"hasNext":true}"#,
        r#"{"incremental":[{"id":"0","data":{"x":{"y":1}},"errors":[{"message":"e1"}]},{"id":"0","subPath":["x"],"data":{"z":2}}],"hasNext":true}"#,
        r#"{"completed":[{"id":"0","errors":[{"message":"e2"}]}],"hasNext":false,"extensions":{"t":1}}"#,
    ]))
    .unwrap();
    assert_eq!(
        merged.to_json_string(),
        r#"{"errors":[{"message":"e0"},{"message":"e1"},{"message":"e2"}],"data":{"o":{"x":{"y":1,"z":2}}},"extensions":{"t":1}}"#
    );
}

#[test]
fn a_bad_merge_panics_with_the_payloads() {
    // A subscription's events are complete responses, not payloads: one
    // merges to itself, two do not.
    let message = panic_message(|| {
        let t = tester(&Feed::default());
        block_on(async {
            t.query("subscription { count(to: 2) }")
                .subscribe()
                .await
                .unwrap()
                .collect_incremental()
                .await
        });
    });
    assert!(
        message.starts_with(
            "the payloads do not merge (at crates/artemis-test/tests/suite/streams.rs:",
        ),
        "{message}"
    );
    assert!(
        message.contains(
            ": payload 1: the first payload is a complete result, yet more payloads follow\n  [0] {\"data\":{\"count\":1}}\n  [1] {\"data\":{\"count\":2}}\n"
        ),
        "{message}"
    );
}

#[test]
fn decoding_round_trips() {
    let t = tester(&Feed::default());
    let payloads = block_on(async {
        t.query(r"{ fast ... @defer { slow } items(n: 2) @stream { id } }")
            .execute_incremental()
            .await
            .unwrap()
            .collect()
            .await
    });
    for p in &payloads {
        let decoded = artemis_test::decode::response_from_json(&p.to_json_string()).unwrap();
        assert_eq!(&decoded, p.response());
    }
    let error = t.execute_blocking(r"{ fast nope }");
    let decoded = artemis_test::decode::response_from_json(&error.to_json_string()).unwrap();
    assert_eq!(&decoded, error.response());
    assert_eq!(
        artemis_test::decode::response_from_json(r#"{"data":{},"oops":1}"#).unwrap_err(),
        "unexpected response key `oops`"
    );
}

#[test]
fn assert_nothing_ready_shows_what_was() {
    let feed = Feed::default();
    let t = tester(&feed);
    let mut s = block_on(t.query("subscription { feed }").subscribe()).unwrap();
    s.assert_nothing_ready();
    feed.push(7);
    let message = panic_message(|| {
        s.assert_nothing_ready();
    });
    assert_eq!(
        message,
        "expected no response to be ready, got 1:\n  [0] {\"data\":{\"feed\":7}}\n"
    );
}
