# Schema-first resolvers

The SDL is the source of truth, and Rust code is checked against it. There
are three schema-first ways to write the Rust side (plus
[code-first](code-first.md) as a fourth, where Rust types define the
schema). Each generates the same `ServerBuilder` calls, so you can mix them
in one server:

| Way | Checked | Example |
|---|---|---|
| The runtime API (`ServerBuilder` calls) | at startup (`build`) | `examples/subgraph` |
| `artemis-schema-first` (`#[resolvers]`, derives) | at compile time, when the schema path is configured, and at startup | `examples/subgraph-macros` |
| `artemis-codegenerator` (`build.rs`) | at compile time (generated traits) and at startup | `examples/subgraph-codegen` |

These examples and `examples/subgraph-code-first` serve the same schema, and
their tests check that all four answer every request identically.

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
  field) a `Stream` of items for `@stream` and list collection. Extract
  inputs from `ctx` before `async move` to keep hot async resolvers on the
  lowest-allocation detached path.
- When you prefer a named `async fn(&Ctx<'_>) -> Result<T, Error>` that
  borrows `&Ctx<'_>` (including `ctx.parent::<T>()`, `ctx.arg_ref`,
  `ctx.data`, and `ctx.local`) directly across `.await`, register it with
  `query_async_fn`, `mutation_async_fn`, or `resolver_async_fn` (and
  `subscription_async_fn`, `subscription_event_async_fn`, `entity_async_fn`,
  `entity_batch_async_fn` for subscriptions and entities):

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

  Borrowing `&Ctx<'_>` across `.await` trades a modest extra per-field
  allocation cost on hot non-root fields for ergonomics; keep the default
  detached closure form for hot fields (see
  [Performance](performance.md#detached-closures-vs-borrowing-async-fn-resolvers)
  for benchmark numbers). In Rust 2024, a stream-returning `async fn` using
  `impl Stream<Item = …> + Send` must add `+ use<>` (or return a concrete
  stream type such as `stream::Iter` or `EventStream`) so the returned stream
  does not capture `&Ctx<'_>`'s lifetimes.
- For specialized registrations: `sync_resolver` registers a sync-only `Ctx`
  closure; `sync_resolver_impl` (`SyncFieldResolver`) and
  `detached_resolver_impl` (`DetachedCoreFieldResolver`) register low-level
  `artemis-core` trait resolvers directly; `resolver_impl` registers
  `AsyncFieldResolver`, `DetachedFieldResolver`, or
  `artemis_core::FieldResolver`.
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
- Request data is attached per request with `Request::data` /
  `Request::data_arc` (see [HTTP and context](http-and-context.md) for HTTP
  context hooks) and read with `ctx.data::<T>()` / `ctx.data_arc::<T>()`.
- An initial root value can be attached per request with `Request::root_value`
  (accepting any `IntoValue`, including raw `Value::object` or typed
  `TypedObject` values) and read from query, mutation, and subscription
  source-stream resolvers with `ctx.parent_value()`, `ctx.parent_field`, or
  `ctx.parent::<T>()` / `ctx.parent_arc::<T>()`.

### App data, request data, and local context

| Kind | Scope | Set via | Read via | Notes |
|---|---|---|---|---|
| App data | Entire `Server` | `ServerBuilder::app_data` / `app_data_arc` | `ctx.data::<T>()` / `data_arc::<T>()` | Shared across all requests (e.g. DB pool, config). |
| Request data | One `Request` | `Request::data` / `data_arc` (or HTTP context hook) | `ctx.data::<T>()` / `data_arc::<T>()` | Checked **before** app data, so request data shadows app data of the same type. |
| Local context | One field's subtree | `WithLocal::new` / `Request::local` | `ctx.local::<T>()` / `local_arc::<T>()` | Layered per subtree; never leaks to sibling fields. |

Values registered with `app_data_arc(Arc<T>)` or `Request::data_arc(Arc<T>)`
are keyed by `T`, **not** `Arc<T>`, so `ctx.data::<Arc<T>>()` fails. Read
them with `ctx.data::<T>()` (borrowing `&T`) or `ctx.data_arc::<T>()`
(cloning `Arc<T>`).

## Request data and custom extractors

Implement `FromRequestCtx` once on an owned domain type (such as an
authenticated caller or tenant) to share extraction logic across both field
resolvers (`Ctx`) and federation entity resolvers (`EntityCtx`), both of
which implement `RequestCtx`:

- `#[extract]` parameters in `#[resolvers]` (and `artemis-code-first`'s
  `#[object]`) accept `FromRequestCtx` directly and run synchronously before
  an `async fn` future starts, keeping the future `'static`.
- Add `impl_from_request_ctx!(MyType);` when you also want to call
  `ctx.extract::<MyType>()` / `entity_ctx.extract::<MyType>()` or satisfy
  `FromCtx` / `FromEntityCtx` bounds.
- `Option<T>` extraction delegates to `from_request_ctx_opt`, which turns any
  `Err` into `Ok(None)` by default; override it when missing data (`Ok(None)`)
  must be distinguished from invalid input (`Err(_)`).
- Take `data: ContextData` (or call `ctx.context_data()`) for an owned,
  `'static` handle to request + app data, request extensions, and cancellation
  without cloning stored values.

```rust
use artemis_schema_first::resolvers;
use artemis_server::{
    ContextData, Error, FromRequestCtx, RequestCtx, Server, impl_from_request_ctx,
};
use artemis_test::Tester;

struct RawMarket(String);

#[derive(Clone)]
struct Market(String);

impl FromRequestCtx for Market {
    fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
        let raw = ctx
            .data_opt::<RawMarket>()
            .ok_or_else(|| Error::new("missing market").with_code("BAD_USER_INPUT"))?;
        Ok(Self(raw.0.clone()))
    }
}

impl_from_request_ctx!(Market);

struct Api;

#[resolvers]
impl Api {
    #[query]
    async fn market(#[extract] m: Market) -> String {
        m.0
    }

    #[query]
    async fn maybe_market(#[extract] m: Option<Market>) -> Option<String> {
        m.map(|m| m.0)
    }

    #[query]
    async fn via_snapshot(data: ContextData) -> Option<String> {
        data.data_opt::<RawMarket>().map(|m| m.0.clone())
    }
}

let server = Server::builder()
    .sdl("type Query { market: String! maybeMarket: String viaSnapshot: String }")
    .register(Api)
    .build()
    .unwrap();
let tester = Tester::new(server);

tester
    .query("{ market maybeMarket viaSnapshot }")
    .data(RawMarket("US".into()))
    .execute_blocking()
    .assert_data(r#"{"market":"US","maybeMarket":"US","viaSnapshot":"US"}"#);

tester
    .execute_blocking("{ maybeMarket viaSnapshot }")
    .assert_data(r#"{"maybeMarket":null,"viaSnapshot":null}"#);
```

## Interfaces and unions

Every interface or union field must resolve to a concrete GraphQL object type
at runtime. Returning a plain `Value::object` without type information fails
with:

```text
Abstract type "<Type>" must resolve to an Object type at runtime for field "<Parent>.<field>".
```

Three ways to supply the concrete type:

1. **Typed structs and derives (recommended):** derive `SimpleObject` on each
   member struct and wrap them in a `#[derive(Union)]` or `#[derive(Interface)]`
   enum. The enum's `IntoValue` preserves the concrete `__typename`
   automatically.
2. **Dynamic `__typename`:** include `"__typename"` in a `Value::object`.
3. **Type resolvers:** register `ServerBuilder::type_resolver("SearchResult", |value, _abstract_type, _data| ...)`
   for one abstract type, or `ServerBuilder::default_type_resolver(...)` as a
   fallback across abstract types (returning `None` falls back to
   `__typename` / `TypedObject::type_name`).

```rust
use artemis_schema_first::{SimpleObject, Union};
use artemis_server::{Server, Value};
use artemis_test::Tester;

#[derive(SimpleObject)]
struct Book { title: String }

#[derive(SimpleObject)]
struct Author { name: String }

#[derive(Union)]
enum SearchResult {
    Book(Book),
    Author(Author),
}

let server = Server::builder()
    .sdl(r#"
        union SearchResult = Book | Author
        type Book { title: String! }
        type Author { name: String! }
        type Query { typed: SearchResult! dynamic: SearchResult! }
    "#)
    .query("typed", |_| Ok(SearchResult::Book(Book { title: "Dune".into() })))
    .query("dynamic", |_| Ok(Value::object([("name", Value::from("Frank Herbert"))])))
    .type_resolver("SearchResult", |value, _, _| {
        value.as_object()?.contains_key("name").then(|| "Author".to_owned())
    })
    .build()
    .unwrap();

Tester::new(server)
    .execute_blocking(r#"{ typed { __typename ... on Book { title } } dynamic { __typename ... on Author { name } } }"#)
    .assert_data(r#"{"typed":{"__typename":"Book","title":"Dune"},"dynamic":{"__typename":"Author","name":"Frank Herbert"}}"#);
```

## Selection-set lookahead

`ctx.selection_set()` (also on `EntityCtx` and `RequestCtx`) returns a
zero-allocation `SelectionSetLookahead` view over the current field's
selection set. Fragment expansion and `@skip`/`@include` evaluation run
lazily when you query it:

- `contains("profile/bio")`: checks a slash-separated path of **schema field
  names** (ignoring aliases; supports `*`, `?`, and `**` globs).
- `contains_any_of(&["profile/bio", "profile/avatar"])`: checks several paths.
- `contains_for_type("Book", "isbn")`: narrows to a concrete member of an
  interface or union.
- `immediate_fields()` / `immediate_fields_for_type(...)`: lists selected
  immediate fields (`SelectedField::name`, `response_name`, `alias`).

```rust
use artemis_schema_first::SimpleObject;
use artemis_server::Server;
use artemis_test::Tester;

#[derive(SimpleObject)]
struct User { id: String, profile: Option<Profile> }

#[derive(SimpleObject)]
struct Profile { bio: String }

let server = Server::builder()
    .sdl("type Query { user: User! } type User { id: ID! profile: Profile } type Profile { bio: String! }")
    .query("user", |ctx| {
        let ss = ctx.selection_set();
        let profile = ss.contains("profile/bio").then(|| Profile { bio: "Loaded on demand".into() });
        Ok(User { id: "1".into(), profile })
    })
    .build()
    .unwrap();
let tester = Tester::new(server);

tester.execute_blocking("{ user { id } }").assert_data(r#"{"user":{"id":"1"}}"#);
tester
    .execute_blocking("{ user { id profile { bio } } }")
    .assert_data(r#"{"user":{"id":"1","profile":{"bio":"Loaded on demand"}}}"#);
```

## Startup checks

`ServerBuilder::build()` checks every registration against the schema at
startup and reports all problems together in `BuildError`. By default,
`Requirements::default()` enforces:

| Check (`Requirements` field) | Default | How to relax |
|---|---|---|
| `root_fields` (`Query`, `Mutation`, `Subscription`) | `true` | `Requirements::none()`, `property_field`, or `FilteredRequirements` |
| `fields_with_arguments` (any object field declaring args) | `true` | `ServerBuilder::property_field("Type", "field")` or `requirements(...)` |
| `entity_resolvers` (resolvable `@key` entities) | `true` | `entity_from_representation` or `requirements(...)` |
| `scalars` (custom scalar coercers) | `false` | set `scalars: true` to require every custom scalar to be registered |

Relax checks selectively with `ServerBuilder::requirements` accepting
`Requirements` or `FilteredRequirements`:

- `Requirements::default().ignore_tag("internal")` — skip elements carrying `@tag(name: "internal")`.
- `ignore_type("LegacyType")` — skip a named type.
- `ignore_field_when(|obj, field| ...)` / `ignore_entity_when(|obj| ...)` — predicate filters.
- `ignore_field_with_schema(|ctx, obj, field| ...)` / `ignore_entity_with_schema(|ctx, obj| ...)` — schema-aware predicates receiving `RequirementContext`.

Other schema-build hooks on `ServerBuilder`:

- `wire_schema(|ctx: &mut SchemaWiringContext<'_>| ...)` / `try_wire_schema`:
  inspect the merged, validated schema (and `app_data`) and register
  resolvers programmatically in one pass before requirement checks run.
- `default_sdl` / `default_sdl_named`: supply fallback `scalar` and
  `directive` definitions that apply only when not declared by user SDL.
- `schema_validation_options(SchemaValidationOptions)`: relax spec schema
  checks (for example `allow_implementer_deprecation(true)`).
- `Server::sdl()`: returns the full executable schema in canonical SDL on any
  server (`Server::service_sdl()` returns subgraph composition SDL for
  federation).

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
emit both value conversions and `artemis_server::schema` metadata, so a type
derived once works in runtime closures, `#[resolvers]`,
`artemis-codegenerator`'s `Config::map_type`, and `artemis_code_first::Schema`.
Parameter attributes and `#[entity]` / `#[entity_key]` syntax are identical
between `#[resolvers]` and `artemis-code-first`'s `#[object]`. Because
`async fn` resolvers return a `'static` future, they cannot borrow from the
context:

| Parameter | Sync | Async | Notes |
|---|---|---|---|
| `name: T`, `#[arg("gqlName")]` | yes | yes | GraphQL argument (camelCased by default) |
| `#[field("name")]` (in `#[entity]` / `#[entity_key]`) | yes | yes | Federation representation field |
| `#[data] x: &T`, `Option<&T>` | yes | **no** | Borrows from context; use `Arc<T>` or `T: Clone` in `async fn` |
| `#[data] x: Arc<T>`, `Option<Arc<T>>`, `T`, `Option<T>` | yes | yes | Shared `Arc<T>` (`data_arc`) or cloned `T` |
| `data: ContextData` | yes | yes | Owned `'static` snapshot of request + app data |
| `#[extract] x: T`, `Option<T>` | yes | yes | `FromRequestCtx`, `FromCtx`, or `FromEntityCtx`; runs before future starts |
| `#[local] x: &T`, `Option<&T>` | yes | **no** | Subtree local context; use `Arc<T>` or `T: Clone` in `async fn` |
| `#[local] x: Arc<T>`, `Option<Arc<T>>`, `T`, `Option<T>` | yes | yes | Shared or cloned local context (`LocalContext` also works by value) |
| `loader: DataLoader<L>`, `#[loader("name")]` | yes | yes | Request-scoped dataloader |
| `#[parent] p: &T`, `Arc<T>`, `T`, `#[parent("f")]` | yes | yes | `T: TypedObject` (`&T` works in both sync and `async fn`; `&Value` is sync-only) |
| `ctx: &Ctx<'_>`, `Ctx<'_>` | yes | **no** | Raw context access |

```rust
use std::sync::Arc;
use artemis_schema_first::resolvers;
use artemis_server::Server;
use artemis_test::Tester;

struct Db { prefix: &'static str }
struct Api;

#[resolvers]
impl Api {
    #[query]
    async fn greet(name: String, #[data] db: Arc<Db>) -> String {
        std::future::ready(()).await;
        format!("{}{name}", db.prefix)
    }
}

let server = Server::builder()
    .sdl("type Query { greet(name: String!): String! }")
    .app_data_arc(Arc::new(Db { prefix: "Hello, " }))
    .register(Api)
    .build()
    .unwrap();

Tester::new(server)
    .execute_blocking(r#"{ greet(name: "Ada") }"#)
    .assert_data(r#"{"greet":"Hello, Ada"}"#);
```

## Code generation

`artemis-codegenerator` runs in `build.rs`. You need `artemis-server` at
runtime and `artemis-codegenerator` as a build dependency:

```toml
[dependencies]
artemis-server = "0.3.0"

[build-dependencies]
artemis-codegenerator = "0.3.0"
```

It writes a struct per object type, an argument struct per field with
arguments, and a resolver trait per type whose fields need code. A missing or
mistyped resolver does not compile.

1. Run `Generator::generate()` in `build.rs` (writes `$OUT_DIR/artemis_schema.rs`
   wrapped in `pub mod schema` and emits `cargo:rerun-if-changed`):

```rust,no_run
use artemis_codegenerator::{CodegenError, Config, Generator};

fn main() -> Result<(), CodegenError> {
    Generator::new()
        .schema("schema") // every .graphql/.graphqls/.gql file below it
        .config(Config::new().resolver_async("Query.book"))
        .generate()?;
    Ok(())
}
```

2. Include the generated module, implement each generated trait, and register
   it with `schema::register(...)`:

```text
include!(concat!(env!("OUT_DIR"), "/artemis_schema.rs"));

struct Books;

impl schema::QueryResolvers for Books {
    async fn book(
        &self,
        _ctx: &artemis_server::Ctx<'_>,
        args: schema::QueryBookArgs,
    ) -> Result<Option<schema::Book>, artemis_server::Error> {
        Ok((args.id == "1").then(|| schema::Book {
            id: args.id,
            title: "Dune".into(),
        }))
    }
}

let server = artemis_server::Server::builder()
    .register(schema::register(Books))
    .build()
    .unwrap();
```

`Generator::render` returns the generated source as a `String` without
writing it to disk (useful in tests or tooling):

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

See `examples/subgraph-codegen` (its `build.rs` and `src/lib.rs`) and the
`artemis-codegenerator` crate docs.
