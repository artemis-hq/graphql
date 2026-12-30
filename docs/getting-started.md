# Getting started

This guide builds a small subgraph: a schema in SDL, resolvers registered
against it, a test, and an HTTP endpoint.

## Dependencies

```toml
[dependencies]
artemis-server = "0.2.0"
artemis-schema-first = "0.2.0"
artemis-axum = "0.2.0"
axum = { version = "0.8", default-features = false, features = ["http1", "tokio"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "net"] }

[dev-dependencies]
artemis-test = "0.2.0"
```

## A schema and its resolvers

The SDL is the source of truth. Derive `SimpleObject` on your domain structs
and register resolvers against the schema's type and field names. `build`
checks every registration against the schema before the server exists:

```rust
use artemis_schema_first::SimpleObject;
use artemis_server::Server;

#[derive(SimpleObject)]
struct Book {
    id: String,
    title: String,
}

let server = Server::builder()
    .sdl(r#"
        type Query { book(id: ID!): Book books: [Book!]! }
        type Book { id: ID! title: String! }
    "#)
    .query("book", |ctx| {
        let id: String = ctx.arg("id")?;
        Ok((id == "1").then(|| Book { id, title: "Dune".into() }))
    })
    .query("books", |_| {
        Ok(vec![Book { id: "1".into(), title: "Dune".into() }])
    })
    .build()
    .expect("every registration matches the schema");
assert!(!server.is_federated());
```

`Book.id` and `Book.title` have no resolver. Object fields without
arguments default to reading the matching field from the returned `Book`
struct (or from a dynamic `Value::object` escape hatch). By default
(`Requirements::default()`), these require a resolver:

- root operation fields (`Query`, `Mutation`, `Subscription`),
- object fields that declare arguments (`Requirements::fields_with_arguments`), and
- resolvable federation entity types (`Requirements::entity_resolvers`).

A missing required resolver, or a resolver for a field that does
not exist, is a build error that lists every problem at once:

```rust
use artemis_server::{DiagnosticCode, Server};

let err = Server::builder()
    .sdl("type Query { a: Int b: Int }")
    .query("a", |_| Ok(1))
    .query("c", |_| Ok(3))
    .build()
    .unwrap_err();
let codes: Vec<DiagnosticCode> = err.diagnostics.iter().map(|d| d.code).collect();
assert_eq!(codes, [DiagnosticCode::UnknownField, DiagnosticCode::MissingResolver]);
```

## Schema files

`ServerBuilder` loads SDL from strings or disk and merges multiple sources:

- `sdl_named("inventory.graphql", include_str!("../schema/inventory.graphql"))`:
  embeds the SDL in the binary while keeping the file name in startup
  diagnostics (`examples/subgraph` uses this). Prefer `include_str!` when
  the schema ships with the binary and you want no runtime file-path
  dependencies.
- `sdl_path(path)` / `sdl_paths([a, b])`: reads a file or recursively loads
  every `.graphql`, `.graphqls`, and `.gql` file under a directory at
  startup, reporting read failures as `DiagnosticCode::SdlRead` in `build`.
  Prefer runtime paths when schemas are mounted or composed outside the
  binary.

## Testing it

`artemis-test` executes requests in process and asserts on the result. It
needs no async runtime: `execute_blocking` drives the request on the
current thread.

```rust
use artemis_server::Server;
use artemis_test::Tester;

let server = Server::builder()
    .sdl("type Query { greet(name: String!): String! }")
    .query("greet", |ctx| Ok(format!("Hello, {}!", ctx.arg::<String>("name")?)))
    .build()
    .unwrap();
let tester = Tester::new(server);

tester
    .query("query($n: String!) { greet(name: $n) }")
    .variable("n", "Ada")
    .execute_blocking()
    .assert_ok()
    .assert_data(r#"{"greet":"Hello, Ada!"}"#);
```

See [testing](testing.md) for more.

## Serving it

`artemis-axum` serves the server over GraphQL over HTTP (POST and GET),
Server-Sent Events, `multipart/mixed` incremental delivery and, with the
`ws` feature, WebSocket:

```rust,no_run
use artemis_axum::GraphQL;
use artemis_server::Server;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let server = Server::builder()
        .sdl("type Query { hello: String! }")
        .query("hello", |_| Ok("world"))
        .build()
        .expect("valid server");
    let app = axum::Router::new().route_service("/graphql", GraphQL::new(server));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:4000").await?;
    axum::serve(listener, app).await
}
```

Attach per-request data from HTTP headers or middleware extensions with
`GraphQL::context`, which accepts either a synchronous or an async hook
(see [HTTP and context](http-and-context.md) for context hooks, response
headers, GraphiQL and graceful shutdown).

`examples/subgraph` is a complete service. It is a federated inventory
subgraph with dataloaders, a custom scalar, mapped errors, per-request
context from a header, a subscription over SSE and WebSocket, and `@defer`
/ `@stream`. Run it with `cargo run -p artemis-example-subgraph`.

## Next

- [Schema-first resolvers](resolvers.md): the three schema-first ways to write them
- [Code-first schemas](code-first.md): the fourth way, defining the schema in Rust
- [HTTP and context](http-and-context.md): context hooks, response headers, caching and shutdown
- [Dataloaders](dataloaders.md)
- [Federation](federation.md)
- [Errors](errors.md)
