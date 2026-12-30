# `@defer` and `@stream`

Incremental delivery is **opt-in**. Call
`ServerBuilder::incremental_delivery(true)` and the schema defines `@defer`
and `@stream`. Without it the directives do not exist, and validation
rejects documents that use them.

`Server::execute_incremental` answers with a stream. The first item is the
initial result (`data`, `pending`, `hasNext: true`). After it comes one
payload per batch of completed deferred fragments and streamed items
(`incremental`, `completed`, `hasNext`). This is the current incremental delivery
format (`pending` ids and `subPath`, as implemented by graphql-js 17), not
the older `path`/`label` one. `Server::execute` still returns the complete,
merged result for the same document.

A list field returning a `Stream` of items (from `query`, `mutation`,
`resolver`, or their `*_async_fn` counterparts) streams its items instead of
returning a whole list. Under
`@stream`, the first `initialCount` items go in the initial result and each
later item is sent as the stream produces it. Without `@stream`, the stream is
collected into the list.

```rust
use artemis_server::{Server, stream};
use artemis_test::{Tester, block_on};

let server = Server::builder()
    .sdl("type Query { fast: String! slow: String! items(n: Int!): [Int!]! }")
    .incremental_delivery(true)
    .query("fast", |_| Ok("now"))
    .query("slow", |_| Ok("later"))
    .query("items", |ctx| Ok(stream::iter(1..=ctx.arg::<i64>("n")?)))
    .build()
    .unwrap();
let tester = Tester::new(server);
let query = "{ fast ... @defer { slow } items(n: 3) @stream(initialCount: 1) }";

block_on(async {
    let incremental = tester
        .query(query)
        .execute_incremental()
        .await
        .unwrap()
        .collect_incremental()
        .await;
    let payloads = incremental.payloads_to_json_strings();
    assert_eq!(
        payloads[0],
        r#"{"data":{"fast":"now","items":[1]},"pending":[{"id":"0","path":[]},{"id":"1","path":["items"]}],"hasNext":true}"#
    );
    // Merged, the payloads hold what `execute` returns. Deferred fields
    // come last: merging appends them, as a client does.
    incremental.merged().assert_data(r#"{"fast":"now","items":[1,2,3],"slow":"later"}"#);
    tester.execute(query).await.assert_data(r#"{"fast":"now","slow":"later","items":[1,2,3]}"#);
});
```

`collect_incremental` also checks the protocol. It fails if `hasNext` is
wrong or a payload follows `hasNext: false`; an id is unknown, announced
twice, never completed, or used after it completed; the initial payload
carries `incremental` or `completed` entries; a later payload carries
`data` or top-level `errors`; a field is delivered twice; or an id is
announced at a path that is not in the data.
`artemis_test::merge_incremental` does the same check and merge for
payloads from anywhere, for example a multipart HTTP body.

## Over HTTP

For HTTP delivery you also need `artemis-axum` (and `artemis-test` with the
`http` feature for transport tests):

```toml
[dependencies]
artemis-server = "0.3.0"
artemis-axum = "0.3.0"

[dev-dependencies]
artemis-test = { version = "0.3.0", features = ["http"] }
```

`artemis-axum` answers a query or mutation whose `Accept` lists
`multipart/mixed` with a `multipart/mixed; boundary="-"` body, one part
per payload. This is on by default; turn it off with
`GraphQL::multipart(false)`. Over SSE, each payload is one `next` event.
Open `multipart/mixed` streams are tracked by `artemis_axum::Shutdown` (see
[graceful shutdown](http-and-context.md#graceful-shutdown)).
`artemis_test::http::HttpRequest::multipart` parses and merges such a
body:

```rust
use artemis_axum::GraphQL;
use artemis_server::Server;
use artemis_test::http::HttpTester;

let server = Server::builder()
    .sdl("type Query { fast: String! slow: String! }")
    .incremental_delivery(true)
    .query("fast", |_| Ok("now"))
    .query("slow", |_| Ok("later"))
    .build()
    .unwrap();
let http = HttpTester::new(GraphQL::new(server));

artemis_test::block_on(async {
    let incremental = http.post("{ fast ... @defer { slow } }").multipart().await;
    assert_eq!(incremental.payloads().len(), 2);
    incremental.merged().assert_data(r#"{"fast":"now","slow":"later"}"#);
});
```

## Semantics worth knowing

The `artemis_core::incremental` module docs have the full model. In short:

- Deferred work starts only after the payload that announces it, so it
  never delays the initial result. Fields shared by deferred and
  non-deferred selections run once.
- Errors stay inside the unit that raised them. A null that bubbles out
  of a deferred fragment's fields stops at the fragment: its `completed`
  entry carries the errors, and it delivers no data. A non-null streamed
  item that errors ends the stream the same way.
- Work whose place in the response disappeared is dropped as soon as that
  is known. Dropping the stream drops everything still pending, including
  list-stream resolvers.
- `Server::execute` and subscriptions ignore the directives. On a
  subscription, validation allows them only with an `if` that can be
  `false`, as graphql-js 17 does.

The executor's publisher and dispatch are model-checked
(`IncrementalDispatch.tla` and `Publisher.tla` in `artemis-core/spec`, see
[specs](specs.md)). See [known limitations](known-limitations.md) for what
the RFC leaves open and what was not checked against other servers.
