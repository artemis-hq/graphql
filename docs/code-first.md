# Code-first schemas

`artemis-code-first` lets you define GraphQL objects, inputs, enums, unions,
interfaces, custom scalars, federation entities, subscriptions and resolvers
directly in Rust. Under the hood, `Schema` builds an
`artemis_parser::Document` and a `ServerBuilder` `Registration`, so every
feature of `artemis-server` — federation, dataloaders, subscriptions,
`@defer`/`@stream`, `DocumentCache`, APQ, OpenTelemetry, `artemis-axum` and
`artemis-test` — works identically to schema-first servers.

Because both paradigms target `ServerBuilder`, you can also mix them in one
**hybrid** subgraph.

## You need

```toml
[dependencies]
artemis-code-first = "0.2.0"
artemis-server = "0.2.0"
```

## Defining types and resolvers

```rust
use artemis_code_first::{Enum, Id, InputObject, Schema, SimpleObject, object};
use artemis_server::Server;
use artemis_test::Tester;

#[derive(Enum, Clone, Copy)]
enum Genre {
    SciFi,
    Fantasy,
}

#[derive(InputObject)]
struct BookFilter {
    genre: Option<Genre>,
}

/// A book in the catalog.
#[derive(SimpleObject, Clone)]
#[graphql(complex)]
struct Book {
    id: Id,
    title: String,
    genre: Genre,
    /// Hidden from the GraphQL schema, kept on the parent value for computed fields.
    #[graphql(skip)]
    author_name: String,
}

#[object(complex)]
impl Book {
    fn byline(&self) -> String {
        format!("{} by {}", self.title, self.author_name)
    }
}

struct Query;

#[object]
impl Query {
    fn books(filter: Option<BookFilter>) -> Vec<Book> {
        let all = vec![Book {
            id: Id::from("1"),
            title: "Dune".into(),
            genre: Genre::SciFi,
            author_name: "Frank Herbert".into(),
        }];
        match filter.and_then(|f| f.genre) {
            Some(g) => all.into_iter().filter(|b| b.genre as u8 == g as u8).collect(),
            None => all,
        }
    }
}

let schema = Schema::builder().query(Query).build();
let sdl = schema.to_sdl();
assert!(sdl.contains("type Book"));
assert!(!sdl.contains("authorName"));

let server = Server::builder().register(schema).build().unwrap();
Tester::new(server)
    .execute_blocking("{ books(filter: { genre: SCI_FI }) { id title byline } }")
    .assert_ok()
    .assert_data(r#"{"books":[{"id":"1","title":"Dune","byline":"Dune by Frank Herbert"}]}"#);
```

- **`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`, and `Interface`**
  are the six unified derives exported by `artemis-schema-first` and
  re-exported here. Each emits both `artemis-server` value conversions and
  `artemis_server::schema` metadata (`GraphQLType`, `OutputType`, `InputType`),
  so a domain type derived once in a schema-first or shared models crate can
  be registered directly in a `Schema` with no wrapper types or `From`
  conversions.
  - **`SimpleObject`** derives `TypedObject`, `IntoValue`, `AsFieldValue`,
    `GraphQLType`, and `OutputType`. The executor carries the struct directly
    as `Value::Typed` (no `Value::Object` round-trip), so `#[graphql(skip)]`
    fields can be arbitrary `Send + Sync + 'static` Rust types and never appear
    in GraphQL responses. Add `#[graphql(complex)]` with a same-crate
    `#[object(complex)] impl Type` block (or `#[object(extends, name = "Type")]`
    from another crate) for computed fields and federation `#[entity]`
    resolvers.
  - **`Scalar`** registers its coercer automatically when any field or argument
    uses it in a `Schema`, and also generates `register_scalar` for
    schema-first `ServerBuilder::register`.
  - **`Union` and `Interface`** derive GraphQL abstract types from enums of
    single-field tuple variants.
- **`#[object]`** turns an inherent `impl` block into a GraphQL object type
  (`Query`, `Mutation`, or any object). Parameter attributes (`#[arg]`,
  `#[field]`, `#[data]`, `#[extract]`, `#[local]`, `#[loader]`, `#[parent]`)
  and `#[entity]` / `#[entity_key]` syntax match `artemis-schema-first`'s
  `#[resolvers]`. Use `#[object(subscription)]` for a `Subscription` root,
  `#[graphql(stream)]` for `@stream` list streams, `#[graphql(skip)]` for helper
  methods, and `#[graphql(default = ...)]` for default argument values. Return
  `WithLocal<T>` (or `Option<WithLocal<T>>` / `Vec<WithLocal<T>>`) to pass
  subtree-scoped `LocalContext` down to descendant resolvers and read it with
  `#[local]` without affecting the generated SDL.
- **Built-in scalars**: `artemis_code_first::Id` re-exports
  `artemis_server::Id` (emitting GraphQL `ID`, while `String` emits `String`),
  and `i32`, `i64`, `u32`, `u64`, and `usize` all map to GraphQL `Int`. See
  [built-in scalar mapping](scalars-and-directives.md#built-in-scalar-mapping)
  for the full cross-tier table and range error rules.
- **Rust doc comments (`///`)** become GraphQL descriptions, and
  **`#[deprecated]`** becomes `@deprecated`.
- **Federation 2**: add `#[graphql(key = "sku")]`, `shareable`, `external`,
  `requires = "..."`, `provides = "..."`, `override_from = "..."`,
  `inaccessible`, `tag = "..."`, declarative `#[entity(key = "sku", loader = MyLoader)]`
  / `#[entity(from_representation)]` on `#[object(complex)]`, or method-level
  `#[entity]` / `#[entity(batch)]` / `#[entity_key(loader = MyLoader)]`.
  `extend schema @link(...)` is emitted
  automatically (or pick a version with
  `SchemaBuilder::federation(FederationVersion::V2_7)`).

See `examples/subgraph-code-first` for the full federated inventory subgraph
tested for equivalence with `examples/subgraph`.

## Hybrid subgraphs (SDL + code-first)

A single `ServerBuilder` can load `.graphql` SDL files with
`artemis-schema-first` resolvers alongside `artemis-code-first` types and
extensions (`#[object(extends, name = "...")]`), sharing the exact same
`#[derive(SimpleObject)]` structs across both sides. Mark SDL-defined structs
with `SchemaBuilder::external_type::<T>()` so code-first fields can
reference them by type without emitting a duplicate definition (or use
`define_external_type!` + `External<T>` for untyped `Value`s):

```rust
use artemis_code_first::{Id, Schema, SimpleObject, object};
use artemis_schema_first::resolvers;
use artemis_server::Server;
use artemis_test::Tester;

const LEGACY_SDL: &str = r#"
    type Query { user(id: ID!): User }
    type User { id: ID! name: String! }
"#;

#[derive(SimpleObject, Clone)]
struct User {
    id: Id,
    name: String,
}

struct LegacyResolvers;

#[resolvers]
impl LegacyResolvers {
    #[query]
    fn user(id: Id) -> User {
        User { id, name: "Ada".into() }
    }
}

#[derive(SimpleObject)]
struct Badge {
    id: Id,
    label: String,
    owner: User,
}

struct UserExt;

#[object(extends, name = "User")]
impl UserExt {
    fn badges(#[parent] user: &User) -> Vec<Badge> {
        vec![Badge {
            id: Id::from("b1"),
            label: "Pioneer".into(),
            owner: user.clone(),
        }]
    }
}

let ext = Schema::builder()
    .external_type::<User>()
    .extend_object(UserExt)
    .build();
let server = Server::builder()
    .sdl(LEGACY_SDL)
    .register(LegacyResolvers)
    .register(ext)
    .build()
    .unwrap();

Tester::new(server)
    .execute_blocking(r#"{ user(id: "1") { name badges { label owner { name } } } }"#)
    .assert_ok()
    .assert_data(r#"{"user":{"name":"Ada","badges":[{"label":"Pioneer","owner":{"name":"Ada"}}]}}"#);
```

## Runtime API without macros

Disable `artemis-code-first`'s default `macros` feature to build schemas
programmatically with `TypeRegistry` and `SchemaBuilder::configure`
without pulling in `syn` or proc macros.
