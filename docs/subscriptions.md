# Subscriptions

You need `artemis-server` for subscription resolvers, `artemis-axum` with
`ws` for WebSocket transport (`sse` is enabled by default), and
`artemis-test` with `ws` (or `http`) for transport tests:

```toml
[dependencies]
artemis-server = "0.3.0"
artemis-axum = { version = "0.3.0", features = ["ws"] }

[dev-dependencies]
artemis-test = { version = "0.3.0", features = ["ws"] }
```

A subscription field has a **subscribe** step that returns a stream of
source events. It can optionally have a per-event step that maps each
event to the field's value. Each event is then executed like a query over
the subscription's selection set.

```rust
use artemis_server::{Server, stream};
use artemis_test::{Tester, block_on};

let server = Server::builder()
    .sdl("type Query { ok: Boolean } type Subscription { greetings(to: [String!]!): String! }")
    .query("ok", |_| Ok(true))
    // The subscribe step: a stream of source events.
    .subscription("greetings", |ctx| Ok(stream::iter(ctx.arg::<Vec<String>>("to")?)))
    // Optional: map each event (`ctx.parent_value()`) to the field's value.
    .subscription_event("greetings", |ctx| {
        Ok(format!("Hello, {}!", ctx.parent_value().as_str().unwrap_or_default()))
    })
    .build()
    .unwrap();
let tester = Tester::new(server);

block_on(async {
    let events = tester
        .query(r#"subscription { greetings(to: ["Ada", "Grace"]) }"#)
        .subscribe()
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(events.len(), 2);
    events[1].assert_data(r#"{"greetings":"Hello, Grace!"}"#);
});
```

- Any `Stream` (the `artemis_server::stream::Stream` re-export of
  `futures-core`'s trait) whose items implement `IntoEvent` works. That
  includes values and `Result<T, E>`. An `Err` item ends the stream with
  an error response.
- `subscription` and `subscription_event` accept synchronous closures, async
  closures, or fallible-setup async closures (`Result<Fut, Error>`). For
  named `async fn(&Ctx<'_>)` resolvers that borrow `&Ctx<'_>` across `.await`,
  use `subscription_async_fn` and `subscription_event_async_fn`. Async
  subscribe steps can await connecting to a broker; per-event steps can use
  dataloaders, and each event gets its own loader scope.
- `Server::subscribe` returns `Err(response)` for a request error, or when
  the subscribe step fails.
- Dropping the stream drops the source stream and any event in progress.
- `Server::execute` answers a subscription operation with a request error
  (`artemis_core::executor::SUBSCRIPTION_NEEDS_STREAM_MESSAGE`). Use `subscribe`.

## Over WebSocket

`artemis-axum`'s `ws` feature serves the `graphql-transport-ws` protocol
(`GraphQLWs`). `on_connection_init` accepts either a synchronous or an async
closure or function, turning the `connection_init` payload (and the upgrade
request's parts) into connection data that every operation's resolvers can
read. `on_operation` is the per-operation hook. You can also set `max_operations`,
`max_message_size`, `connection_init_timeout` (4408), `keep_alive` and
`shutdown` (1001):

```rust
use artemis_axum::ws::{ConnectionData, GraphQLWs};
use artemis_server::{Server, Value, stream};
use artemis_test::ws::WsClient;

struct Viewer(String);

let server = Server::builder()
    .sdl("type Query { ok: Boolean } type Subscription { hello: String! }")
    .query("ok", |_| Ok(true))
    .subscription("hello", |ctx| {
        let name = ctx.data_opt::<Viewer>().map_or("stranger", |v| v.0.as_str()).to_owned();
        Ok(stream::iter([format!("hi {name}")]))
    })
    .build()
    .unwrap();
let ws = GraphQLWs::new(server).on_connection_init(|init| {
    Ok(match init.payload_field("user") {
        Some(Value::String(u)) => ConnectionData::new().data(Viewer(u.clone())),
        _ => ConnectionData::new(),
    })
});

tokio::runtime::Runtime::new().unwrap().block_on(async {
    // An in-memory socket: no network, no timers.
    let mut client = WsClient::connect(&ws);
    assert_eq!(client.init(Some(r#"{"user":"ada"}"#)).await, r#"{"type":"connection_ack"}"#);
    client.subscribe("1", "subscription { hello }");
    let responses = client.collect_for("1").await.unwrap();
    responses[0].assert_data(r#"{"hello":"hi ada"}"#);
    client.close().await;
});
```

`GraphQLWs` is a `tower::Service`: mount it at its own route with
`Router::route_service("/graphql/ws", ws)` (see `routes` in
`examples/subgraph/src/lib.rs`).

## Over SSE

With the `sse` feature (on by default), a POST or GET that accepts
`text/event-stream` gets GraphQL over Server-Sent Events in the "distinct
connections" mode. Each response is a `next` event, followed by
`complete`. `GraphQL::sse_keep_alive` sets the comment heartbeat (default
12 s), and `GraphQL::shutdown` ends open streams.

```rust
use artemis_axum::GraphQL;
use artemis_server::{Server, stream};
use artemis_test::http::HttpTester;

let server = Server::builder()
    .sdl("type Query { ok: Boolean } type Subscription { count(to: Int!): Int! }")
    .query("ok", |_| Ok(true))
    .subscription("count", |ctx| Ok(stream::iter(1..=ctx.arg::<i64>("to")?)))
    .build()
    .unwrap();
let http = HttpTester::new(GraphQL::new(server).sse_keep_alive(None));

artemis_test::block_on(async {
    let r = http
        .post("subscription { count(to: 2) }")
        .accept("text/event-stream")
        .send()
        .await;
    r.assert_status(200);
    let events = r.sse_responses();
    events[0].assert_data(r#"{"count":1}"#);
    events[1].assert_data(r#"{"count":2}"#);
});
```

The single-connection SSE mode (reservations) is not implemented. See
[known limitations](known-limitations.md).

## Graceful shutdown

An open SSE stream keeps `axum::serve(...).with_graceful_shutdown(...)`
waiting indefinitely, and `axum::serve` does not wait for WebSockets at all.
Share an `artemis_axum::Shutdown` with `GraphQL::shutdown` and
`GraphQLWs::shutdown`; see
[HTTP and context](http-and-context.md#graceful-shutdown).
