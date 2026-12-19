//! Subscription workloads shared by the `subscription` (criterion) and
//! `allocs` benches: one schema serving the same selections as a query
//! and as a subscription, an always-ready source, and a fan-out source.

#![allow(dead_code, unreachable_pub)]

pub mod core_fixtures;
pub mod incremental_fixtures;
pub mod instrumentation_fixtures;

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};

use artemis_core::subscription::{event_stream, iter};
use artemis_core::{FieldError, OrderedMap, Schema, SchemaBuilder, Stream, Value};

/// The selection of a small event (3 fields).
pub const SMALL_SELECTION: &str = "{ id title score }";
/// The selection of a list-heavy event (3 + 100 × 4 fields).
pub const LIST_SELECTION: &str = "{ id title items { id title score active } }";
/// A subscription with variables, root arguments, a named fragment, and a directive.
pub const VARS_FRAG_SUBSCRIPTION: &str = "\
subscription Watch($skip: Boolean = false, $tag: String = \"v1\", $limit: Int = 10) {
  tagged(tag: $tag, limit: $limit) { ...EventFields }
}
fragment EventFields on Event {
  id
  title
  score @skip(if: $skip)
}";
/// The matching query document for `VARS_FRAG_SUBSCRIPTION`.
pub const VARS_FRAG_QUERY: &str = "\
query Watch($skip: Boolean = false, $tag: String = \"v1\", $limit: Int = 10) {
  tagged(tag: $tag, limit: $limit) { ...EventFields }
}
fragment EventFields on Event {
  id
  title
  score @skip(if: $skip)
}";

pub fn vars_frag_variables() -> OrderedMap<String, Value> {
    let mut vars = OrderedMap::with_capacity(3);
    vars.insert("skip".to_owned(), Value::Boolean(false));
    vars.insert("tag".to_owned(), Value::from("production-v2"));
    vars.insert("limit".to_owned(), Value::Int(25));
    vars
}

pub fn event(items: usize) -> Value {
    let items: Vec<Value> = (0..i64::try_from(items).unwrap())
        .map(|i| {
            Value::object([
                ("id", Value::Int(i)),
                ("title", Value::String(format!("Item {i}"))),
                ("score", Value::Int(i * 10)),
                ("active", Value::Boolean(i % 2 == 0)),
            ])
        })
        .collect();
    Value::object([
        ("id", Value::Int(1)),
        ("title", Value::from("Event")),
        ("score", Value::Int(7)),
        ("items", Value::List(items)),
    ])
}

/// `Query.small` / `Query.list` and `Subscription.small` /
/// `Subscription.list` return the same values (`small` has no items,
/// `list` 100), so a subscription event and a query execute the same
/// selection. The subscription sources are always ready: each `next()`
/// on the response stream executes one event. `Subscription.fanout`
/// streams from `fanout`.
pub fn schema(fanout: &Broadcast) -> Schema {
    let small = Arc::new(event(0));
    let list = Arc::new(event(100));
    let fanout = fanout.clone();
    let (qs, qt, ql) = (Arc::clone(&small), Arc::clone(&small), Arc::clone(&list));
    let st = Arc::clone(&small);
    SchemaBuilder::new()
        .add_sdl(
            r"
            type Item { id: Int! title: String! score: Int! active: Boolean! }
            type Event { id: Int! title: String! score: Int! items: [Item!]! }
            type Query { small: Event! tagged(tag: String, limit: Int): Event! list: Event! }
            type Subscription { small: Event! tagged(tag: String, limit: Int): Event! list: Event! fanout: Event! }
            ",
        )
        .sync_resolver("Query", "small", move |_| Ok((*qs).clone()))
        .sync_resolver("Query", "tagged", move |_| Ok((*qt).clone()))
        .sync_resolver("Query", "list", move |_| Ok((*ql).clone()))
        .sync_subscription("Subscription", "small", move |_| {
            let small = Arc::clone(&small);
            Ok(event_stream(iter(std::iter::repeat_with(move || {
                Ok((*small).clone())
            }))))
        })
        .sync_subscription("Subscription", "tagged", move |_| {
            let st = Arc::clone(&st);
            Ok(event_stream(iter(std::iter::repeat_with(move || {
                Ok((*st).clone())
            }))))
        })
        .sync_subscription("Subscription", "list", move |_| {
            let list = Arc::clone(&list);
            Ok(event_stream(iter(std::iter::repeat_with(move || {
                Ok((*list).clone())
            }))))
        })
        .sync_subscription("Subscription", "fanout", move |_| {
            Ok(event_stream(fanout.subscribe()))
        })
        .build()
        .expect("valid bench schema")
}

#[derive(Default)]
struct Queue {
    items: VecDeque<Value>,
    waker: Option<Waker>,
}

/// A fan-out source: every subscriber receives every published event.
#[derive(Clone, Default)]
pub struct Broadcast {
    queues: Arc<Mutex<Vec<Weak<Mutex<Queue>>>>>,
}

pub struct Receiver(Arc<Mutex<Queue>>);

impl Stream for Receiver {
    type Item = Result<Value, FieldError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut q = self.0.lock().unwrap();
        if let Some(v) = q.items.pop_front() {
            return Poll::Ready(Some(Ok(v)));
        }
        q.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Broadcast {
    pub fn subscribe(&self) -> Receiver {
        let q = Arc::new(Mutex::new(Queue::default()));
        self.queues.lock().unwrap().push(Arc::downgrade(&q));
        Receiver(q)
    }

    /// Deliver `event` to every live subscriber.
    pub fn publish(&self, event: &Value) {
        let mut queues = self.queues.lock().unwrap();
        queues.retain(|q| q.strong_count() > 0);
        for q in queues.iter().filter_map(Weak::upgrade) {
            let mut q = q.lock().unwrap();
            q.items.push_back(event.clone());
            if let Some(w) = q.waker.take() {
                w.wake();
            }
        }
    }
}
