//! Subscription workloads comparing `Server::subscribe` against raw
//! `artemis_core::subscribe`.

use std::sync::Arc;

use artemis_core::subscription::{event_stream, iter};
use artemis_core::{
    EventContext, EventScope, ExecutionRequest, RequestData, Schema, SchemaBuilder, Value,
};
use artemis_server::{Request, ResponseStream, Server, stream};

use super::workloads::{
    AuthorLoader, LOADER_SDL, OrgLoader, core_loaders, core_registry, post_items, server_loaders,
};

/// One subscription workload on the server and on raw core: the source is
/// always ready, so each `next()` on an established response stream
/// executes one event.
pub struct SubscriptionWorkload {
    pub name: &'static str,
    /// Resolved fields per event.
    pub fields: u64,
    pub query: &'static str,
    pub server: Server,
    pub core: Arc<Schema>,
    /// Core's per-event scope (fresh loaders), when the workload loads.
    pub core_scope: Option<Arc<dyn EventScope>>,
}

impl SubscriptionWorkload {
    pub async fn subscribe_server(&self) -> ResponseStream {
        self.server
            .subscribe(Request::new(self.query))
            .await
            .unwrap_or_else(|e| panic!("{}: {}", self.name, e.to_json_string()))
    }

    pub async fn subscribe_core(&self) -> artemis_core::ResponseStream<'static> {
        let mut request = ExecutionRequest::new(self.query);
        if let Some(scope) = &self.core_scope {
            request = request.event_scope(Arc::clone(scope));
        }
        artemis_core::subscribe(Arc::clone(&self.core), request)
            .await
            .unwrap_or_else(|e| panic!("{}: {}", self.name, e.to_json_string()))
    }

    /// Check both paths produce the same events.
    pub fn assert_equivalent(&self, rt: &tokio::runtime::Runtime) {
        let (s, c) = rt.block_on(async {
            let mut s = self.subscribe_server().await;
            let mut c = self.subscribe_core().await;
            (s.next().await.unwrap(), c.next().await.unwrap())
        });
        assert!(s.errors.is_empty(), "{}: {:?}", self.name, s.errors);
        assert_eq!(
            s.to_json_string(),
            c.to_json_string(),
            "{}: server and core events differ",
            self.name
        );
    }

    pub fn all() -> Vec<Self> {
        vec![
            subscription_plain("event small (4 fields)", 0, 4),
            subscription_plain_with_unused_loaders(),
            subscription_plain("event list_100 (404 fields)", 100, 404),
            subscription_dataloader(),
        ]
    }
}

const EVENT_SDL: &str = r"
type Query { x: Int }
type Item { id: Int! title: String! score: Int! active: Boolean! }
type Event { id: Int! title: String! score: Int! items: [Item!]! }
type Subscription { events: Event! }
";

fn event(items: i64) -> Value {
    Value::object([
        ("id", Value::Int(1)),
        ("title", Value::from("Event")),
        ("score", Value::Int(7)),
        (
            "items",
            Value::List(
                (0..items)
                    .map(|i| {
                        Value::object([
                            ("id", Value::Int(i)),
                            ("title", Value::String(format!("Item {i}"))),
                            ("score", Value::Int(i * 10)),
                            ("active", Value::Boolean(i % 2 == 0)),
                        ])
                    })
                    .collect(),
            ),
        ),
    ])
}

/// Events straight from the source (the event is the field's value).
fn subscription_plain(name: &'static str, items: i64, fields: u64) -> SubscriptionWorkload {
    let value = Arc::new(event(items));
    let v = Arc::clone(&value);
    let server = Server::builder()
        .sdl(EVENT_SDL)
        .query("x", |_| Ok(1))
        .subscription("events", move |_| {
            let v = Arc::clone(&v);
            Ok(stream::iter(std::iter::repeat_with(move || (*v).clone())))
        })
        .build()
        .unwrap();
    let core = SchemaBuilder::new()
        .add_sdl(EVENT_SDL)
        .sync_resolver("Query", "x", |_| Ok(Value::Int(1)))
        .sync_subscription("Subscription", "events", move |_| {
            let v = Arc::clone(&value);
            Ok(event_stream(iter(std::iter::repeat_with(move || {
                Ok((*v).clone())
            }))))
        })
        .build()
        .unwrap();
    let query = if items == 0 {
        "subscription { events { id title score } }"
    } else {
        "subscription { events { id title items { id title score active } } }"
    };
    SubscriptionWorkload {
        name,
        fields,
        query,
        server,
        core: Arc::new(core),
        core_scope: None,
    }
}

/// Same small event selection on a server that has dataloaders registered
/// globally (used by other queries/fields), while this subscription's
/// selection set uses none of them.
fn subscription_plain_with_unused_loaders() -> SubscriptionWorkload {
    let value = Arc::new(event(0));
    let v = Arc::clone(&value);
    let server = Server::builder()
        .sdl(EVENT_SDL)
        .loader(AuthorLoader)
        .loader(OrgLoader)
        .query("x", |_| Ok(1))
        .subscription("events", move |_| {
            let v = Arc::clone(&v);
            Ok(stream::iter(std::iter::repeat_with(move || (*v).clone())))
        })
        .build()
        .unwrap();
    let core = SchemaBuilder::new()
        .add_sdl(EVENT_SDL)
        .sync_resolver("Query", "x", |_| Ok(Value::Int(1)))
        .sync_subscription("Subscription", "events", move |_| {
            let v = Arc::clone(&value);
            Ok(event_stream(iter(std::iter::repeat_with(move || {
                Ok((*v).clone())
            }))))
        })
        .build()
        .unwrap();
    SubscriptionWorkload {
        name: "event small (unused loaders)",
        fields: 4,
        query: "subscription { events { id title score } }",
        server,
        core: Arc::new(core),
        core_scope: None,
    }
}

struct CoreEventLoaders;

impl EventScope for CoreEventLoaders {
    fn event_context(&self, subscription_data: &RequestData) -> EventContext {
        let (data, dispatcher) = core_registry(subscription_data.clone());
        EventContext {
            data,
            dispatcher: Some(dispatcher),
        }
    }
}

/// Each event is 100 posts resolved through two levels of dataloaders,
/// with a fresh loader registry per event.
fn subscription_dataloader() -> SubscriptionWorkload {
    let sdl = format!("{LOADER_SDL} type Subscription {{ posts: [Post!]! }}");
    let server = Server::builder()
        .sdl(sdl.as_str())
        .query("posts", |ctx| Ok(post_items(ctx.arg::<i64>("n")?)))
        .subscription("posts", |_| {
            Ok(stream::iter(std::iter::repeat_with(|| post_items(100))))
        });
    let server = server_loaders(server).build().unwrap();
    let core = SchemaBuilder::new()
        .add_sdl(&sdl)
        .sync_resolver("Query", "posts", |_| Ok(Value::Null))
        .sync_subscription("Subscription", "posts", |_| {
            Ok(event_stream(iter(std::iter::repeat_with(|| {
                Ok(post_items(100))
            }))))
        });
    let core = core_loaders(core).build().unwrap();
    SubscriptionWorkload {
        name: "event dataloader (100 posts, 2 levels)",
        fields: 1 + 100 * 5,
        query: "subscription { posts { id author { name org { name } } } }",
        server,
        core: Arc::new(core),
        core_scope: Some(Arc::new(CoreEventLoaders)),
    }
}
