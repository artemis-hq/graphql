# Schema-first resolvers

The SDL is the source of truth, and Rust code is checked against it. There
are three ways to write the Rust side. Each generates the same
`ServerBuilder` calls, so you can mix them in one server:

| Way | Checked | Example |
|---|---|---|
| The runtime API (`ServerBuilder` calls) | at startup (`build`) | `examples/subgraph` |
| `artemis-schema-first` (`#[resolvers]`, derives) | at compile time, when the schema path is configured, and at startup | `examples/subgraph-macros` |
| `artemis-codegenerator` (`build.rs`) | at compile time (generated traits) and at startup | `examples/subgraph-codegen` |

The three examples serve the same schema. Their tests check that all
three answer every request identically.

## The runtime API

A resolver is a closure over a `Ctx`. Return domain structs deriving
`SimpleObject` (with `#[graphql(skip)]` for Rust-only fields that child
resolvers need without exposing them in the schema) and read the typed parent
with `ctx.parent::<T>()` (or `ctx.parent_arc::<T>()` to carry it into an
`async move` block). Dynamic `Value::object` and `ctx.parent_field` remain
available as an escape hatch:

```rust
use artemis_schema_first::SimpleObject;
use artemis_server::Server;
use artemis_test::Tester;

struct Catalog { currency: &'static str }

#[derive(SimpleObject)]
struct Product {
    sku: String,
    #[graphql(skip)]
    cents: i64,
}

let server = Server::builder()
    .sdl(r#"
        type Query { product(sku: ID!): Product }
        type Product { sku: ID! price(withTax: Boolean = false): String! }
    "#)
    // Shared by every request, looked up by type.
    .app_data(Catalog { currency: "EUR" })
    .query("product", |ctx| {
        let sku: String = ctx.arg("sku")?;
        Ok(Product { sku, cents: 1999 })
    })
    // A field resolver reads its typed parent (including internal fields).
    .resolver("Product", "price", |ctx| {
        let cents = ctx.parent::<Product>()?.cents;
        let with_tax: bool = ctx.arg("withTax")?;
        let cents = if with_tax { cents * 120 / 100 } else { cents };
        let catalog = ctx.data::<Catalog>()?;
        Ok(format!("{}.{:02} {}", cents / 100, cents % 100, catalog.currency))
    })
    .build()
    .unwrap();

Tester::new(server)
    .execute_blocking(r#"{ product(sku: "a") { price taxed: price(withTax: true) } }"#)
    .assert_data(r#"{"product":{"price":"19.99 EUR","taxed":"23.98 EUR"}}"#);
```

- `query`, `mutation` and `resolver` are the default registration methods.
  Each accepts a synchronous closure (`|ctx| Ok(value)`), an async closure
  (`|ctx| async move { ... }`), a fallible-setup async closure
  (`|ctx| { let x = ctx.arg("x")?; Ok(async move { ... }) }`), or (on a list
  field) a `Stream` of items for `@stream` and list collection. Extracting
  inputs from `ctx` before `async move` keeps async resolvers on the
  executor's detached fast path (`resolve_detached_borrowed`) with minimal
  boxed future state and zero parent cloning.
- When readability matters more than minimizing per-field allocation overhead,
  you can write a named `async fn(&Ctx<'_>) -> Result<T, Error>` that borrows
  `&Ctx<'_>` (including `ctx.parent::<T>()`, `ctx.arg_ref`, `ctx.data`, and
  `ctx.local`) directly across `.await` and register it with `query_async_fn`,
  `mutation_async_fn`, or `resolver_async_fn` (and `subscription_async_fn`,
  `subscription_event_async_fn`, `entity_async_fn`, `entity_batch_async_fn`
  for subscriptions and entities):

  ```rust
  use artemis_schema_first::SimpleObject;
  use artemis_server::{Ctx, Error, Server};
  use artemis_test::Tester;

  #[derive(SimpleObject)]
  struct Product {
      sku: String,
      #[graphql(skip)]
      warehouse: String,
  }

  async fn product(ctx: &Ctx<'_>) -> Result<Option<Product>, Error> {
      let sku = ctx.arg_ref::<&str>("sku")?;
      std::future::ready(()).await;
      Ok((sku == "a").then(|| Product {
          sku: sku.to_owned(),
          warehouse: "east-1".into(),
      }))
  }

  async fn warehouse_label(ctx: &Ctx<'_>) -> Result<String, Error> {
      let code = &ctx.parent::<Product>()?.warehouse;
      std::future::ready(()).await;
      Ok(format!("Warehouse {code}"))
  }

  let server = Server::builder()
      .sdl(r#"
          type Query { product(sku: ID!): Product }
          type Product { sku: ID! warehouseLabel: String! }
      "#)
      .query_async_fn("product", product)
      .resolver_async_fn("Product", "warehouseLabel", warehouse_label)
      .build()
      .unwrap();

  Tester::new(server)
      .execute_blocking(r#"{ product(sku: "a") { warehouseLabel } }"#)
      .assert_data(r#"{"product":{"warehouseLabel":"Warehouse east-1"}}"#);
  ```

  Named `async fn` resolvers adapt directly to `AsyncFieldResolver` /
  `AsyncStreamResolver` / `AsyncEntityResolver` with zero extra boxing or
  dynamic dispatch beyond that borrowing path, and route field resolvers
  through `FieldResolver::resolve_owned` (`OwnedResolveContext`). Compared to
  the detached closure form on the 2-level dataloader N+1 benchmark (100
  posts, 200 non-root async field calls; see [Performance](performance.md#detached-closures-vs-borrowing-async-fn-resolvers)):

  - with `#[derive(SimpleObject)]` typed parents: `+100` allocations
    (`2,380` vs `2,280`, `+4.4%`), `+47 KB` (`250 KB` vs `203 KB`), and
    `~14%` higher median latency (`94.0 µs` vs `82.5 µs`; retaining the parent
    `Arc` across `.await` prevents moving non-`Copy` sibling fields like
    `Author.name`, and the boxed future carries `OwnedResolveContext`);
  - with dynamic `Value::Object` parents: `+600` allocations (`2,649` vs
    `2,049`, `+29.3%`), `+65 KB` (`271 KB` vs `206 KB`), and `~20%` higher
    median latency (`107.0 µs` vs `89.0 µs`; each non-root call clones the
    parent `Value::Object` map into `OwnedResolveContext`).

  Keep the default detached closure form (or `DetachedFieldResolver`) for hot
  non-root fields. In Rust 2024, a stream-returning `async fn` using
  `impl Stream<Item = …> + Send` must add `+ use<>` (or return a concrete
  stream type such as `stream::Iter` or `EventStream`) so the returned stream
  does not capture `&Ctx<'_>`'s lifetimes.
- For trait-based resolvers whose futures borrow `&self` and `&Ctx<'_>` across
  `.await`, use `resolver_impl` (`AsyncFieldResolver`, `DetachedFieldResolver`, or
  `artemis_core::FieldResolver`).
- Output structs deriving `SimpleObject` implement `TypedObject` and
  `IntoValue`: the executor carries the struct directly as `Value::Typed`
  without allocating an intermediate `Value::Object` map, reads visible fields
  directly (moving them when unshared), and downcasts the parent in O(1) for
  `ctx.parent::<T>()` and `ctx.parent_arc::<T>()`. If a field resolver
  is registered for a field that the struct also has, the registered resolver
  takes precedence while still seeing the struct's original field via
  `ctx.parent::<T>()`.
- Other values convert through `IntoValue` (results) and `FromValue` /
  `FromValueRef` (arguments and dynamic `ctx.parent_field` /
  `ctx.parent_field_ref` lookups). These are implemented for the built-in
  scalars (`bool`, `i32`, `i64`, `u32`, `u64`, `usize`, `f64`, `String`,
  `Id` — see [built-in scalar mapping](scalars-and-directives.md#built-in-scalar-mapping)),
  `Option`, `Vec`, `Value` and `OrderedMap`, and derived by the macros.
- `Registration` groups registrations. `ServerBuilder::register` applies
  them.
- Request data is attached per request with `Request::data` (a transport's
  context hook does this) and read with `ctx.data::<T>()`.
- An initial root value can be attached per request with `Request::root_value`
  (accepting any `IntoValue`, including raw `Value::object` or typed
  `TypedObject` values) and read from query, mutation, and subscription
  source-stream resolvers with `ctx.parent_value()`, `ctx.parent_field`, or
  `ctx.parent::<T>()` / `ctx.parent_arc::<T>()`.

## Local context

When a parent field computes contextual state that only applies to its own
subtree (such as a resolved tenant, locale, currency, or authorization scope)
without polluting sibling fields, return `WithLocal<T>` and read it in
descendant resolvers via `ctx.local::<T>()` / `ctx.local_opt::<T>()` (or
`#[local]` in macros):

```rust
use artemis_schema_first::{SimpleObject, resolvers};
use artemis_server::{Server, WithLocal};
use artemis_test::Tester;

#[derive(Clone)]
struct Currency(&'static str);

#[derive(SimpleObject)]
struct Org {
    invoice: Invoice,
}

#[derive(SimpleObject, Clone)]
struct Invoice {
    #[graphql(skip)]
    cents: i64,
}

struct Billing;

#[resolvers]
impl Billing {
    #[query]
    fn org(id: String) -> WithLocal<Org> {
        let cur = if id == "eu" { "EUR" } else { "USD" };
        let org = Org {
            invoice: Invoice { cents: 1999 },
        };
        WithLocal::new(org, Currency(cur))
    }

    #[resolver(Invoice)]
    fn total(#[parent] invoice: &Invoice, #[local] cur: &Currency) -> String {
        format!("{}.{:02} {}", invoice.cents / 100, invoice.cents % 100, cur.0)
    }
}

let server = Server::builder()
    .sdl(r#"
        type Query { org(id: ID!): Org! }
        type Org { invoice: Invoice! }
        type Invoice { total: String! }
    "#)
    .register(Billing)
    .build()
    .unwrap();

Tester::new(server)
    .execute_blocking(r#"{ eu: org(id: "eu") { invoice { total } } us: org(id: "us") { invoice { total } } }"#)
    .assert_data(r#"{"eu":{"invoice":{"total":"19.99 EUR"}},"us":{"invoice":{"total":"19.99 USD"}}}"#);
```

- `LocalContext` is a layered, persistent, type-keyed map: child fields can add
  new types with `WithLocal::new` / `.with(...)` without clobbering parent
  types, shadow a parent type for their subtree only, or explicitly replace /
  clear inherited state with `WithLocal::replace` / `WithLocal::clear`.
- `WithLocal<T>` works in `Option<WithLocal<T>>`, `Vec<WithLocal<T>>`
  (per-item local context), `WithLocal<Vec<WithLocal<T>>>`, federation
  entities, subscriptions, `@defer`, and `@stream`.
- Seed initial local context on a request with `Request::local`.

## Macros

Depend on `artemis-schema-first` alongside `artemis-server`. `#[resolvers]`
on an `impl` block registers its marked functions with typed arguments, typed
outputs (`#[derive(SimpleObject)]`), and typed parents (`#[parent] p: &T` in
both sync and `async` resolvers, `Arc<T>`, or owned `T` — with
`#[parent("field")]` and `Value` still available as escape hatches):

```rust
use artemis_schema_first::{SimpleObject, resolvers};
use artemis_server::Server;
use artemis_test::Tester;

#[derive(SimpleObject)]
struct Book {
    id: String,
    title: String,
    #[graphql(skip)]
    author: String,
}

struct Books;

#[resolvers]
impl Books {
    #[query]
    fn book(id: String) -> Option<Book> {
        (id == "1").then(|| Book {
            id,
            title: "Dune".into(),
            author: "Frank Herbert".into(),
        })
    }

    #[resolver(Book)]
    fn byline(#[parent] book: &Book) -> String {
        format!("{} by {}", book.title, book.author)
    }
}

let server = Server::builder()
    .sdl(r#"
        type Query { book(id: ID!): Book }
        type Book { id: ID! title: String! byline: String! }
    "#)
    .register(Books)
    .build()
    .unwrap();
Tester::new(server)
    .execute_blocking(r#"{ book(id: "1") { title byline } }"#)
    .assert_data(r#"{"book":{"title":"Dune","byline":"Dune by Frank Herbert"}}"#);
```

With `[package.metadata.artemis] schema = "path/to/schema.graphql"` in
`Cargo.toml`, the macros also check names, `@key` fields, argument types
(using the shared [built-in scalar mapping](scalars-and-directives.md#built-in-scalar-mapping)),
and `SimpleObject` structs (unknown fields, missing fields without
`#[graphql(resolvers = "...")]`, wrong types and nullability) against the SDL
at compile time (see the `artemis-schema-first` crate docs and
`examples/subgraph-macros`). Federation entities can be declared directly on
the `#[resolvers]` impl block when no function body is needed
(`#[entity(Product, key = "sku", loader = ProductLoader)]` or
`#[entity(Product, from_representation)]`), or on methods for custom logic
(`#[entity(Product)]`, `#[entity(Product, batch)]`, or
`#[entity_key(Product, loader = ProductLoader)]`). The six data-type derives
(`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union` and `Interface`)
are shared across every Artemis tier — `artemis-code-first` re-exports the exact
same macros. Each derive emits both the `artemis-server` value conversions and
`artemis_server::schema` metadata, so a type derived once works in runtime
closures, `#[resolvers]`, `artemis-codegenerator`'s `Config::map_type`, and
`artemis_code_first::Schema` (without needing to depend on `artemis-code-first`).
Parameter attributes (`#[arg]`, `#[field]`, `#[data]`, `#[local]`,
`#[loader]`, `#[parent]`) and `#[entity]` / `#[entity_key]` syntax
are identical between `#[resolvers]` and `artemis-code-first`'s `#[object]`.

## Code generation

`artemis-codegenerator` runs in `build.rs`. It writes a struct per object
type, an argument struct per field with arguments, and a resolver trait per
type whose fields need code. A missing or mistyped resolver does not
compile. `Generator::render` returns the code without writing it:

```rust
use artemis_codegenerator::{Config, Generator};

let code = Generator::new()
    .schema_str("books.graphql", "type Query { book(id: ID!): Book } type Book { id: ID! title: String! }")
    .config(Config::new().resolver_async("Query.book"))
    .render()
    .unwrap();
assert!(code.contains("pub trait QueryResolvers"));
assert!(code.contains("pub struct QueryBookArgs"));
assert!(code.contains("-> impl Future<Output = Result<Option<Book>, Error>> + Send;"));
```

Async resolvers are configured with `Config::resolver_async`,
`Config::entity_async`, `Config::list_stream_async`, and
`Config::subscription_event_async`:

- Every async resolver method — root fields (`Query`, `Mutation`,
  `Subscription`), non-root object fields receiving `parent: &T`, federation
  entities, and list streams — returns
  `impl Future<Output = Result<T, Error>> + Send` and is implemented as plain
  `async fn`, borrowing `&self`, `&Ctx<'_>` (or `&EntityCtx<'_>`), and
  `parent: &T` across `.await` with no `Box::pin` and no `use<'a>`.
- Stream resolvers (`Config::list_stream`, `Config::list_stream_async`, and
  `Subscription` fields) return an unboxed RPITIT stream
  `Result<impl Stream<Item: StreamItem<T>> + Send + use<Self>, Error>` (or
  the async `Future` equivalent), accepting both infallible `T` items and
  fallible `Result<T, E>` items with no `Box::pin` and no `EventStream`.
- Both generated object structs and `Config::map_type` domain structs
  implement `TypedObject` and are carried behind `Value::Typed(Arc<dyn TypedObject>)`,
  passing `parent: &T` via `Ctx::parent::<T>()` with zero-copy `Arc` sharing
  across `.await`.

Use `Config::map_type` to bind GraphQL object types to existing
`#[derive(SimpleObject)]` domain structs, and `Config::scalar`,
`Config::field_type`, or `Config::arg_type` to pick `artemis_server::Id` or
any of the five `Int` types (`i32`, `i64`, `u32`, `u64`, `usize`; see
[built-in scalar mapping](scalars-and-directives.md#built-in-scalar-mapping)).

In a real crate, `build.rs` calls `generate()`, and the crate includes
`$OUT_DIR/artemis_schema.rs`. See `examples/subgraph-codegen` (its
`build.rs` and `src/lib.rs`) and the `artemis-codegenerator` crate docs.
