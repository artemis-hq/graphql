# HTTP, context and auth

`artemis-axum` serves an `artemis-server` over HTTP, Server-Sent Events,
`multipart/mixed` incremental delivery and (feature `ws`) WebSocket.

## You need

```toml
[dependencies]
artemis-server = "0.2.0"
artemis-axum = "0.2.0"          # add features = ["ws"] for WebSocket, ["graphiql"] for GraphiQL
axum = { version = "0.8", default-features = false, features = ["http1", "tokio"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "net"] }
```

## Request context and auth

`GraphQL::context` runs after a request is decoded and before execution. It
takes the HTTP request's `Parts` (method, URI, headers, middleware
extensions) by value and the decoded `Request`, and returns either:

- `Result<Request, Response>` synchronously (zero future boxing), or
- a `Send + 'static` future resolving to `Result<Request, Response>` (for
  async token verification; `parts` is owned and usable across `.await`).

Returning `Ok(request)` continues to execution with any data attached via
`Request::data`; returning `Err(response)` sends that HTTP response instead
(for example `401 Unauthorized`).

To compose multiple hooks without cloning `Parts`, use `GraphQL::and_context`,
whose hooks borrow `&Parts` (sync or async; read needed values from `parts`
before `async move`). **Ordering rule:** `and_context` hooks run in
registration order, and the owned-`Parts` `context` hook always runs **last**.
Calling `.context(...)` replaces the entire chain, discarding any earlier
`.context(...)` *and* every earlier `.and_context(...)`:

| Registration | Hooks run per request |
|---|---|
| `.and_context(a).and_context(b)` | `a`, then `b` |
| `.context(a).and_context(b)` | `b`, then `a` |
| `.context(a).context(b)` | `b` (`a` is discarded) |
| `.and_context(a).context(b)` | `b` (`a` is discarded) |

If any hook returns `Err(response)`, later context hooks, execution, and
response hooks do not run.

### Headers to typed `Viewer`, guards, and error codes

Attach a typed struct in the context hook, then check it in resolvers (see
[resolvers](resolvers.md#request-data-and-custom-extractors) for reusable
`FromRequestCtx` / `#[extract]` guards):

```rust
use artemis_axum::GraphQL;
use artemis_schema_first::SimpleObject;
use artemis_server::{Error, Server, codes};
use artemis_test::ExpectedError;
use artemis_test::http::HttpTester;
use axum::http::StatusCode;
use axum::response::IntoResponse;

#[derive(SimpleObject, Clone)]
struct Viewer {
    id: String,
    #[graphql(skip)]
    is_admin: bool,
}

async fn verify_token(token: &str) -> Option<Viewer> {
    match token {
        "Bearer ada-admin" => Some(Viewer { id: "ada".into(), is_admin: true }),
        "Bearer bob-user" => Some(Viewer { id: "bob".into(), is_admin: false }),
        _ => None,
    }
}

let server = Server::builder()
    .sdl(r#"
        type Query { me: Viewer }
        type Mutation { resetCatalog: Boolean! }
        type Viewer { id: ID! }
    "#)
    .query("me", |ctx| Ok(ctx.data_opt::<Viewer>().cloned()))
    .mutation("resetCatalog", |ctx| {
        let viewer = ctx.data_opt::<Viewer>().ok_or_else(|| {
            Error::new("authentication required").with_code(codes::UNAUTHENTICATED)
        })?;
        if !viewer.is_admin {
            return Err(Error::new("admin role required").with_code(codes::FORBIDDEN));
        }
        Ok(true)
    })
    .build()
    .unwrap();

// Async context hook: rejects invalid credentials with HTTP 401;
// anonymous requests pass through so public queries still work.
let graphql = GraphQL::new(server).context(|parts, request| async move {
    let Some(header) = parts.headers.get("authorization") else {
        return Ok(request);
    };
    match header.to_str().ok() {
        Some(token) => match verify_token(token).await {
            Some(viewer) => Ok(request.data(viewer)),
            None => Err(StatusCode::UNAUTHORIZED.into_response()),
        },
        None => Err(StatusCode::UNAUTHORIZED.into_response()),
    }
});

let http = HttpTester::new(graphql);
let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
rt.block_on(async {
    // Bad token -> HTTP 401 before GraphQL execution.
    http.post("{ me { id } }")
        .header("authorization", "Bearer wrong")
        .send()
        .await
        .assert_status(401);

    // Anonymous -> allowed on public query, UNAUTHENTICATED on guarded mutation.
    http.post("mutation { resetCatalog }")
        .send()
        .await
        .assert_status(200)
        .graphql()
        .assert_error(
            ExpectedError::message("authentication required").code(codes::UNAUTHENTICATED),
        );

    // Authenticated non-admin -> FORBIDDEN.
    http.post("mutation { resetCatalog }")
        .header("authorization", "Bearer bob-user")
        .send()
        .await
        .assert_status(200)
        .graphql()
        .assert_error(ExpectedError::message("admin role required").code(codes::FORBIDDEN));

    // Admin -> succeeds.
    http.post("mutation { resetCatalog }")
        .header("authorization", "Bearer ada-admin")
        .send()
        .await
        .assert_status(200)
        .graphql()
        .assert_ok()
        .assert_data(r#"{"resetCatalog":true}"#);
});
```

### WebSocket `connection_init` payload

Browsers cannot set custom HTTP headers on a WebSocket upgrade. With the
`ws` feature, `GraphQLWs::on_connection_init` (sync or async) receives a
`ConnectionInit` carrying both the upgrade request's headers
(`init.parts().headers`) and the client's `connection_init` payload
(`init.payload_field("...")`). Return `Ok(ConnectionData::new().data(viewer))`
to attach data to every operation on the connection, or
`Err(ConnectionRejection::new("..."))` to close with `4403`:

```rust
use artemis_axum::ws::{ConnectionData, ConnectionInit, ConnectionRejection, GraphQLWs};
use artemis_server::{Server, Value, stream};

struct Viewer(String);

fn viewer_from_init(init: ConnectionInit) -> Result<ConnectionData, ConnectionRejection> {
    let header = init.parts().headers.get("x-user-id").map(|h| h.to_str().ok());
    let id = match (header, init.payload_field("x-user-id")) {
        (Some(h), _) => h,
        (None, Some(Value::String(id))) => Some(id.as_str()),
        (None, Some(Value::SharedStr(id))) => Some(id.as_ref()),
        (None, Some(_)) => None,
        (None, None) => return Ok(ConnectionData::new()),
    };
    match id.map(str::trim) {
        Some(id) if !id.is_empty() => Ok(ConnectionData::new().data(Viewer(id.to_owned()))),
        _ => Err(ConnectionRejection::new("invalid x-user-id")),
    }
}

let server = Server::builder()
    .sdl("type Query { me: String } type Subscription { ticks: Int! }")
    .query("me", |ctx| Ok(ctx.data_opt::<Viewer>().map(|v| v.0.clone())))
    .subscription("ticks", |_| Ok(stream::iter(0..1)))
    .build()
    .unwrap();
let _ws = GraphQLWs::new(server).on_connection_init(viewer_from_init);
```

### Per-user dataloaders

Register a dataloader factory that inspects request data with
`ServerBuilder::loader_factory_with_data` (or `loader_factory_with_context`
when the factory also needs server-wide `app_data`):

```rust
use std::collections::HashMap;
use artemis_dataloader::{BatchLoader, DataLoader};
use artemis_server::{Request, Server};
use artemis_test::Tester;

#[derive(Clone)]
struct Viewer { tenant: String }

struct ScopedItems { tenant: String }

impl BatchLoader for ScopedItems {
    type Key = i64;
    type Value = String;
    type Error = std::convert::Infallible;

    async fn load_batch(&self, keys: &[i64]) -> Result<HashMap<i64, String>, Self::Error> {
        Ok(keys.iter().map(|&k| (k, format!("{}:{k}", self.tenant))).collect())
    }
}

let server = Server::builder()
    .sdl("type Query { item(id: Int!): String }")
    .loader_factory_with_data(|data| {
        let tenant = data.get::<Viewer>().map_or("public", |v| v.tenant.as_str());
        DataLoader::new(ScopedItems { tenant: tenant.to_owned() })
    })
    .query("item", |ctx| {
        let loader = ctx.loader::<ScopedItems>()?;
        let id: i64 = ctx.arg("id")?;
        Ok(async move { Ok(loader.load(id).await?) })
    })
    .build()
    .unwrap();

Tester::new(server)
    .request(Request::new("{ item(id: 7) }").data(Viewer { tenant: "acme".into() }))
    .execute_blocking()
    .assert_ok()
    .assert_data(r#"{"item":"acme:7"}"#);
```

## `GraphQLRequest` and `GraphQLResponse` handlers

When you prefer axum extractors (`State`, `HeaderMap`, custom auth
extractors) over the `GraphQL` service, extract `GraphQLRequest`, attach
request data, and call `.execute(&server).await` to produce a
`GraphQLResponse`:

```rust
use artemis_axum::{GraphQLRequest, GraphQLResponse};
use artemis_server::Server;
use artemis_test::http::HttpTester;
use axum::Router;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::routing::post;

struct Tenant(String);

async fn handler(
    State(server): State<Server>,
    headers: HeaderMap,
    request: GraphQLRequest,
) -> GraphQLResponse {
    let tenant = headers
        .get("x-tenant")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("public");
    request.data(Tenant(tenant.to_owned())).execute(&server).await
}

let server = Server::builder()
    .sdl("type Query { tenant: String! }")
    .query("tenant", |ctx| Ok(ctx.data::<Tenant>()?.0.clone()))
    .build()
    .unwrap();

let app = Router::new()
    .route("/graphql", post(handler).get(handler))
    .with_state(server);

let http = HttpTester::new(app);
let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
rt.block_on(async {
    http.post("{ tenant }")
        .header("x-tenant", "eu")
        .send()
        .await
        .assert_status(200)
        .graphql()
        .assert_data(r#"{"tenant":"eu"}"#);
});
```

`GraphQLRequest` handles single-response HTTP only (no GraphiQL page, SSE,
or `multipart/mixed`) and uses axum's `DefaultBodyLimit` (2 MiB unless
overridden; see [limits](limits.md)). If you execute manually via
`into_parts()`, keep the GET/HEAD `allowed_operations` restriction and
forward `federated_trace()` when federated tracing is enabled.

## Response headers

Resolvers record outgoing HTTP headers through `Ctx` (and `EntityCtx`)
without coupling to an HTTP crate:

- `ctx.set_response_header(name, value)` replaces any earlier value for
  `name` (case-insensitive).
- `ctx.append_response_header(name, value)` appends a value without removing
  earlier entries (for example `Vary` or `Set-Cookie`).
- `ctx.response_headers()` returns a cloneable `'static`
  `ResponseHeadersHandle` for `async move` blocks.

Invalid HTTP header names or values are silently ignored.

`artemis-axum` applies these headers on both `GraphQL` and `GraphQLResponse`,
while protecting transport-owned headers: `Content-Type`, `Allow`,
`Content-Length`, `Content-Encoding`, `Transfer-Encoding`, and
`Cache-Control` on persisted-operation errors (`PERSISTED_QUERY_NOT_FOUND`,
`PERSISTED_QUERY_NOT_SUPPORTED`, `PERSISTED_QUERY_NOT_IN_LIST`, where the
transport sets `Cache-Control: private, no-cache, must-revalidate`).

For direct access to the outgoing `axum::response::Response` (for example to
inspect `gql.errors` or `gql.extensions`, or adjust status codes), attach
`GraphQL::on_response` or `GraphQL::and_on_response`. Hooks run after
`response.headers` and transport headers are applied: `.and_on_response`
appends in registration order, while `.on_response` replaces all previous
response hooks.

**Single responses only:** resolver headers and `on_response` /
`and_on_response` hooks reach HTTP only on single-body responses. They are
dropped on streamed responses (`text/event-stream`, `multipart/mixed`,
subscriptions, `@defer`/`@stream`), because the HTTP response head is sent
before streamed payloads. `on_response` hooks also do not run on
pre-execution rejections or context-hook `Err(response)` / timeouts.

```rust
use artemis_axum::GraphQL;
use artemis_server::Server;
use artemis_test::http::HttpTester;
use axum::http::HeaderValue;

let server = Server::builder()
    .sdl("type Query { item: String! }")
    .query("item", |ctx| {
        ctx.append_response_header("vary", "Accept-Language");
        let headers = ctx.response_headers();
        Ok(async move {
            headers.insert("x-source", "primary");
            Ok("widget")
        })
    })
    .build()
    .unwrap();

let graphql = GraphQL::new(server).and_on_response(|gql, http_resp| {
    let state = if gql.is_ok() { "ok" } else { "err" };
    http_resp.headers_mut().insert("x-graphql", HeaderValue::from_static(state));
});

let http = HttpTester::new(graphql);
let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
rt.block_on(async {
    let resp = http.post("{ item }").send().await;
    resp.assert_status(200);
    assert_eq!(resp.header("vary"), Some("Accept-Language"));
    assert_eq!(resp.header("x-source"), Some("primary"));
    assert_eq!(resp.header("x-graphql"), Some("ok"));
});
```

## `@cacheControl`

Enable Apollo `@cacheControl` calculation with
`ServerBuilder::cache_control(CacheControlOptions::new())`. When the schema
does not already declare `directive @cacheControl`, `cache_control(...)`
injects it (and `enum CacheControlScope` unless already declared). If you
install `CacheControlInstrumentation` manually, pass
`.default_sdl(CACHE_CONTROL_DIRECTIVE_SDL)`, provided your SDL does not declare
the enum itself.

| `CacheControlOptions` field | Default | Effect |
|---|---|---|
| `default_max_age` | `0` | Fallback `maxAge` (seconds) for root fields and non-inheriting composite fields |
| `allow_zero_max_age` | `false` | Emit `Cache-Control: max-age=0, public\|private` when overall `maxAge == 0` |
| `set_http_header` | `true` | Write the computed `Cache-Control` header onto `ExecutionResponse::headers` |
| `include_extension` | `false` | Attach Apollo v1 hints in `extensions.cacheControl` |

Calculation follows Apollo Cache Control rules for queries (mutations and
subscriptions are ignored):

- Composite return types (`OBJECT`, `INTERFACE`, `UNION`, including
  federation `_entities` by concrete resolved type) start from their type's
  `@cacheControl`; field hints override type hints.
- `inheritMaxAge: true` lets a composite field inherit its parent's `maxAge`
  when its return type sets no `maxAge` (a return type's `maxAge` wins over
  a field's `inheritMaxAge`, and `maxAge` alongside `inheritMaxAge: true` on
  the same directive is ignored).
- Overall `maxAge` is the minimum across resolved fields; overall `scope` is
  `PRIVATE` if any resolved field or type is `PRIVATE`.
- Resolvers (and entity resolvers) can override a field's policy dynamically
  with `ctx.set_cache_hint(CacheHint::...)` (`CacheHint::new().max_age(n)`,
  `CacheHint::private()`, `CacheHint::public()`, `CacheHint::no_cache()`,
  `CacheHint::max_age_only(n)`). Each `Some` component replaces that field's
  static or default component before overall aggregation.

- **Uncacheable responses emit no `Cache-Control` header.** Unlike Apollo
  Server 4 (which sends `Cache-Control: no-store`), Artemis omits the header
  when overall `maxAge == 0` (unless `allow_zero_max_age(true)`), on errors,
  and on mutations or subscriptions. Add `no-store` in `GraphQL::on_response`
  or `Instrumentation::on_execute_end` if you need it. A non-plugin
  `Cache-Control` header set by a resolver (such as `no-store`) is left
  untouched, whereas plugin-form `max-age=<N>, public|private` headers are
  merged conservatively.
- **Incremental responses (`@defer` / `@stream`) suppress cache control.**
  Both the initial payload and follow-up payloads emit neither a
  `Cache-Control` header nor `extensions.cacheControl`, and dynamic
  `set_cache_hint` calls during incremental execution are ignored. (A client
  that does not negotiate `multipart/mixed` receives a normal single merged
  response with cache control applied.)

```rust
use artemis_axum::GraphQL;
use artemis_schema_first::SimpleObject;
use artemis_server::{CacheControlOptions, CacheHint, Server};
use artemis_test::http::HttpTester;

#[derive(SimpleObject)]
struct Post {
    title: String,
    author: Author,
}

#[derive(SimpleObject)]
struct Author {
    name: String,
}

let server = Server::builder()
    .sdl(r#"
        type Query {
            post(draft: Boolean = false): Post @cacheControl(maxAge: 60)
        }
        type Post {
            title: String!
            author: Author! @cacheControl(inheritMaxAge: true)
        }
        type Author {
            name: String!
        }
    "#)
    .cache_control(CacheControlOptions::new())
    .query("post", |ctx| {
        if ctx.arg::<bool>("draft")? {
            ctx.set_cache_hint(CacheHint::private().max_age(10));
        }
        Ok(Post {
            title: "Notes".into(),
            author: Author { name: "Ada".into() },
        })
    })
    .build()
    .unwrap();

let http = HttpTester::new(GraphQL::new(server));
let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
rt.block_on(async {
    let pub_resp = http.post("{ post { title author { name } } }").send().await;
    assert_eq!(pub_resp.header("cache-control"), Some("max-age=60, public"));

    let draft_resp = http.post("{ post(draft: true) { title } }").send().await;
    assert_eq!(draft_resp.header("cache-control"), Some("max-age=10, private"));
});
```

## GraphiQL

Enabling the `graphiql` feature of `artemis-axum` (off by default; loads
GraphiQL assets from `unpkg.com`) serves the GraphiQL IDE **by default** on
every `GraphQL::new(server)` endpoint for `GET` / `HEAD` requests without a
`query` parameter whose `Accept` header prefers `text/html`.

Because Cargo unifies features across a workspace, enabling `graphiql` in
one crate turns it on for every `GraphQL` endpoint in that binary. Disable it
explicitly in production with `GraphQL::new(server).graphiql(false)`, or
serve `artemis_axum::graphiql::page(Some("/graphql"))` on a separate route
when you only want it exposed in development.

## Graceful shutdown

`axum::serve(...).with_graceful_shutdown(...)` waits for in-flight HTTP
responses to finish. An open SSE or `multipart/mixed` stream does not end by
itself and would block shutdown indefinitely, and `axum::serve` does not
track upgraded WebSocket connections at all.

Pass a shared `Shutdown::new()` handle to `GraphQL::shutdown(...)` and
(feature `ws`) `GraphQLWs::shutdown(...)`. Calling `shutdown.trigger()` ends
SSE streams with `complete`, closes `multipart/mixed` bodies with their
close delimiter, and closes WebSocket connections with `1001 Going Away`
(streams opened afterwards close immediately).

- `shutdown.active_streams()` returns the number of currently open SSE,
  multipart, and WebSocket streams.
- `shutdown.is_drained()` returns `true` once triggered and all tracked
  streams have dropped.
- `shutdown.wait_drained().await` waits until triggered and drained.
- `shutdown.trigger_and_wait().await` triggers immediately when called (even
  if the returned future is dropped before polling) and waits until drained.

In production, trigger `Shutdown` from `axum::serve`'s graceful-shutdown
future and await `wait_drained()` after `axum::serve` returns so upgraded
WebSocket connections also finish draining:

```rust,no_run
use std::future::Future;
use artemis_axum::ws::GraphQLWs;
use artemis_axum::{GraphQL, Shutdown};
use artemis_server::Server;

async fn serve(
    listener: tokio::net::TcpListener,
    server: Server,
    signal: impl Future<Output = ()> + Send + 'static, // e.g. `async { let _ = tokio::signal::ctrl_c().await; }`
) -> std::io::Result<()> {
    let shutdown = Shutdown::new();
    let drain = shutdown.clone();
    let app = axum::Router::new()
        .route_service("/graphql", GraphQL::new(server.clone()).shutdown(shutdown.clone()))
        .route_service("/graphql/ws", GraphQLWs::new(server).shutdown(shutdown.clone()));

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            signal.await;
            shutdown.trigger();
        })
        .await?;

    drain.wait_drained().await;
    Ok(())
}
```

In tests, drive draining directly:

```rust
use std::pin::Pin;
use std::task::{Context, Poll};
use artemis_axum::{GraphQL, Shutdown};
use artemis_server::{Server, stream};
use artemis_test::http::HttpTester;

struct NeverStream;
impl stream::Stream for NeverStream {
    type Item = i32;
    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<i32>> {
        Poll::Pending
    }
}

let server = Server::builder()
    .sdl("type Query { ok: Boolean! } type Subscription { ticks: Int! }")
    .query("ok", |_| Ok(true))
    .subscription("ticks", |_| Ok(NeverStream))
    .build()
    .unwrap();

let shutdown = Shutdown::new();
let http = HttpTester::new(GraphQL::new(server).shutdown(shutdown.clone()));

let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
rt.block_on(async {
    let mut sse = http.post("subscription { ticks }").sse().await;
    assert_eq!(shutdown.active_streams(), 1);
    assert!(!shutdown.is_drained());

    let drain = shutdown.clone();
    let close = tokio::spawn(async move {
        assert!(sse.next_response().await.is_none()); // ends cleanly with `complete`
    });
    drain.trigger_and_wait().await;
    close.await.unwrap();

    assert_eq!(shutdown.active_streams(), 0);
    assert!(shutdown.is_drained());
});
```
