# Testing with `artemis-test`

`artemis-test` is a dev-dependency for testing subgraphs. It runs requests
in process against a `Server`, asserts on the response with failure
messages that show it, and decodes HTTP, SSE, multipart and WebSocket
responses back into the same `TestResponse` type. The runtime crates do
not depend on it.

```toml
[dev-dependencies]
artemis-test = { version = "0.2.0", features = ["ws"] } # or "http", or none
```

## Requests and assertions

```rust
use artemis_server::{Error, Server, Value};
use artemis_test::{ExpectedError, Tester};

#[derive(Debug, PartialEq)]
struct Viewer(&'static str);

let server = Server::builder()
    .sdl("type Query { me: String! items: [Int!]! fail: Int }")
    .query("me", |ctx| Ok(ctx.data::<Viewer>()?.0))
    .query("items", |_| Ok(vec![1, 2, 3]))
    .query("fail", |_| -> Result<Value, Error> { Err(Error::new("nope").with_code("TEAPOT")) })
    .build()
    .unwrap();
let tester = Tester::new(server);

let r = tester.query("{ me items }").data(Viewer("ada")).execute_blocking();
r.assert_ok();
assert_eq!(r.get::<String>("me"), "ada");          // typed, by dotted path
assert_eq!(r.get::<i64>("items.2"), 3);            // digits index lists
assert_eq!(r.get_ref::<&[Value]>("items").len(), 3);
r.assert_data_at("items", "[1,2,3]");             // JSON comparison

tester
    .execute_blocking("{ fail items }")
    .assert_error(ExpectedError::message("nope").path("fail").code("TEAPOT"))
    .assert_data(r#"{"fail":null,"items":[1,2,3]}"#);
```

When an assertion fails, it panics at the caller's line. The message says
what differed and includes the whole response, for example:

```text
expected no errors, got 1:
  [0] "nope" at `fail` extensions {"code":"TEAPOT"}
response: {"errors":[{"message":"nope","locations":[{"line":1,"column":3}],"path":["fail"],"extensions":{"code":"TEAPOT"}}],"data":{"fail":null,"items":[1,2,3]}}
```

`ExpectedError::message` matches exactly, and `message_containing` matches a
substring. `.path` and `.code` are optional. `assert_errors` checks the
whole list in order.

## Federation, streams and transports

- `tester.entities([EntityRepresentation::new("Product").field("upc", "1")], "... on
  Product { name }")` sends `_entities`. `tester.assert_subgraph_sdl(&[SDL])`
  checks `_service { sdl }` and the federation additions (see
  [federation](federation.md)).
- `subscribe()` and `execute_incremental()` return a `TestStream`. With it
  you can `take(n)`, `collect()`, or `collect_incremental()`, which checks
  the protocol and merges the payloads. `next_ready()`, `drain_ready()`
  and `assert_nothing_ready()` poll without waiting, so a test can check
  that nothing was sent before an event, with no timers (see
  [subscriptions](subscriptions.md)). `assert_nothing_ready()` also fails
  when the stream has ended: "nothing yet" means still open.
- `block_on` is a dependency-free executor for plain `#[test]` functions.
  Calls may nest. It panics instead of hanging when the future is pending
  and nothing holds its waker any more (it can never complete). The core,
  dataloader and server crates need no runtime. Everything also works with
  `.await` under `#[tokio::test]`.
- With the `http` feature, `http::HttpTester` wraps any `artemis-axum`
  service or axum `Router`. It provides `post`/`get` builders, status and
  header assertions, `graphql()` to decode the body, `sse_responses()`,
  `sse()` for reading events as they arrive, and `multipart()`. The SSE
  and multipart readers fail on a body that is cut short, lacks its
  `complete` event or close delimiter, or has anything after it. With the
  `ws` feature, `ws::WsClient` speaks `graphql-transport-ws` over an
  in-memory socket that checks every frame the server writes against the
  protocol and fails the test on the first violation.

The four examples' tests use all of this. `examples/subgraph/tests`
cover the HTTP, SSE and WebSocket paths in process. The equivalence tests
in `examples/subgraph-macros`, `examples/subgraph-codegen`, and
`examples/subgraph-code-first` (`tests/equivalence.rs`) compare
`TestResponse`s across all four implementations.

## Typed client queries

There are no typed client-side query builders. A test writes the query
as a string, and `get::<T>` decodes what it needs. Generating builders from
the schema (selection sets per type, fragments on abstract types, typed
arguments) is a larger feature than this crate's scope, so it was left
out.

## Overhead

`cargo bench -p artemis-test --bench overhead_allocs` prints allocations
per operation (and `--features ws --bench transports_allocs` does the same
for the HTTP, SSE, multipart and WebSocket helpers). `Tester::execute`
allocates as much as `Server::execute` (it moves the response).
`collect_incremental` borrows the collected payloads and only clones the
merged data values into the merged response (about 1.25–1.5x the
allocations of draining the stream). The `overhead`, `transports` and
`tail_latency` benches measure wall-clock time.
