# artemis-schema-first

Schema-first proc macros and the six unified data-type derives for
`artemis-server`: `#[resolvers]` and friends register functions with typed
arguments and parents, and the `SimpleObject`, `InputObject`, `Enum`,
`Scalar`, `Union` and `Interface` derives (re-exported identically by
`artemis-code-first`) implement both value conversions and
`artemis_server::schema` metadata. Given a schema path, they check names
and types against the SDL at compile time.

Part of [Artemis](https://github.com/artemis-hq/graphql), a Rust GraphQL
stack for federation subgraphs. See the
[schema-first resolvers guide](https://github.com/artemis-hq/graphql/blob/main/docs/resolvers.md)
and `examples/subgraph-macros`.

Artemis is at `0.3.0` (`0.x`): breaking API changes may still occur in minor releases.

## Importing

```toml
[dependencies]
artemis-server = "0.3.0"
artemis-schema-first = "0.3.0"
```

```rust,ignore
use artemis_schema_first::{resolvers, Enum, InputObject, SimpleObject};
```

If `artemis-server` is renamed in `Cargo.toml`, pass its path with
`crate = ...` (`#[resolvers(crate = ::my_server)]`,
`#[graphql(crate = ::my_server)]`).

## Resolvers

Put `#[resolvers]` on an inherent `impl` block (implementing `Registration`
for `builder.register(MyResolvers)`) or apply the attributes directly to
free functions (generating `register_<name>(ServerBuilder) -> ServerBuilder`):

| Attribute | Registers | Builder call |
|---|---|---|
| `#[query]`, `#[query("name")]` | a field of the query root type | `query` |
| `#[mutation]`, `#[mutation("name")]` | a field of the mutation root type | `mutation` |
| `#[subscription]`, `#[subscription("name")]` | the subscribe resolver of a subscription root field | `subscription` |
| `#[resolver(Type)]`, `#[resolver(Type.field)]`, `#[resolver("field")]` (inside `#[resolvers(Type)]`) | `Type.field` | `resolver` |
| `stream` on `#[query]`, `#[mutation]`, `#[resolver]` (e.g. `#[query(stream)]`, `#[resolver(Type.field, stream)]`) | a list-stream resolver of a list field (`@stream` / collected) | `query` / `mutation` / `resolver` |
| `#[entity(Type)]` | a per-representation reference resolver | `entity` |
| `#[entity(Type, batch)]` | a batch reference resolver | `entity_batch` |
| `#[entity(Type, key = "field", loader = L)]` (or `key = ["a", "b"]`) on `#[resolvers]` impl or unit struct | dataloader-backed reference resolver reading key field(s) directly | `entity_loader*` |
| `#[entity_key(Type, loader = L)]` on a sync function | dataloader-backed reference resolver with custom key projection (`K` or `Option<K>`) | `entity_loader_*with_key` |
| `#[entity(Type, from_representation)]` on `#[resolvers]` impl or unit struct | a representation passthrough (no lookup) | `entity_from_representation` |

- Field names default to camelCase of the Rust function name;
  `#[resolvers(Type)]` supplies a default type for `#[resolver]`,
  `#[entity]`, and `#[entity_key]`.
- Functions may be sync or `async` and may take `&self` (wrapped in an
  `Arc` shared across requests). Returning `Result<T, E>` routes `E: Into<Error>`
  through the server's error mapping.

## Parameters

| Parameter | Receives |
|---|---|
| `name: T` | GraphQL argument `name` (camelCased), via `FromValue`; `#[arg("gqlName")]` renames it |
| `#[data] x: &T`, `Option<&T>` | application or request data (`Ctx::data` / `Ctx::data_opt`) |
| `#[data] x: Arc<T>`, `Option<Arc<T>>`, `T`, `Option<T>` | shared or cloned app/request data (usable in `async fn`) |
| `data: ContextData` (bare, `#[data]`, or `#[extract]`) | owned `'static` snapshot of request + app data (`Ctx::context_data`) |
| `#[extract] x: T`, `Option<T>` | custom extractor (`FromRequestCtx`, `FromCtx`, or `FromEntityCtx`), run synchronously before `async fn` starts |
| `#[local] x: &T`, `Option<&T>`, `Arc<T>`, `Option<Arc<T>>`, `T`, `Option<T>` | subtree local context (`Ctx::local` / `Ctx::local_opt`) |
| `local: &LocalContext` / `LocalContext` | the subtree `LocalContext` map (by value in `async fn`) |
| `loader: DataLoader<L>`, `#[loader("name")]` | this request's dataloader |
| `#[parent] p: &T`, `Arc<T>`, `T` | typed parent (`T: TypedObject`, e.g. `#[derive(SimpleObject)]`); `&T` works in sync and `async fn` |
| `#[parent] p: &Value`, `Value`, `T` | raw parent `Value` or `T: FromValue` escape hatch |
| `#[parent("field")] f: T` | one field of the parent value |
| `ctx: &Ctx<'_>` / `Ctx<'_>` | the context itself (sync resolvers) |

In `#[entity]` and `#[entity_key]` functions, plain parameters read
representation fields (`#[field("name")]` renames them), `#[rep] key: T`
(or `#[rep] keys: Vec<T>` in `#[entity(batch)]`) deserializes via
`FromRepresentation` (`#[derive(Representation)]`), and `EntityCtx<'_>`,
`Representation`, or `Vec<Representation>` give raw access.

`async fn`s return `'static` futures, so take `Arc<T>`, owned values,
`ContextData`, or `#[extract]` rather than `&T` or `&Ctx<'_>`. Similarly,
sync `#[subscription]` and `stream` resolvers taking borrowed parameters
return `impl Stream<Item = T> + Send + use<>` under Edition 2024.

## Derives

All six schema-metadata derives (`SimpleObject`, `InputObject`, `Enum`,
`Scalar`, `Union`, `Interface`) are shared identically with
`artemis-code-first`, emitting both value conversions and
`artemis_server::schema` metadata alongside `Representation`
(`FromRepresentation`):

- **`SimpleObject`** (named-field struct): `TypedObject`, `IntoValue`,
  `AsFieldValue`, `GraphQLType`, `OutputType`. Supports `#[graphql(skip)]`,
  `#[graphql(unchecked)]`, `#[graphql(resolvers = ...)]`,
  `#[graphql(complex)]`, and federation directives (`key`, `shareable`,
  `tag`, `inaccessible`).
- **`InputObject`** (named-field struct): `FromValue` (`Self` & `Box<Self>`),
  `GraphQLType`, `InputType`. Supports `default`, `default = expr`,
  `default_sdl = "..."`, `one_of`, `unchecked`, and `skip`.
- **`Representation`** (named-field struct): `FromRepresentation` for
  Apollo Federation `_entities`, ignoring `"__typename"` and unknown fields
  by default (`deny_unknown_fields` opts in to strictness). Supports `name`,
  `rename_all`, `default`, `typename`, and `skip`.
- **`Enum`** (unit-only enum): `FromValue`, `IntoValue`, `AsFieldValue`,
  `GraphQLType`, `InputType`, `OutputType` (`SCREAMING_SNAKE_CASE` default).
- **`Scalar`**: `FromValue` / `InputType` (omitted with `output_only`),
  `IntoValue`, `AsFieldValue`, `TakeFieldValue`, `GraphQLType`, `OutputType`,
  plus `register_scalar` with `coercer = T`, `serialize = f, parse = g`, or
  `custom` (`CustomScalar`), and inline `to_value = f, from_value = g`.
- **`Union` / `Interface`** (single-field tuple-variant enums): `IntoValue`
  (`Self` & `Box<Self>`), `GraphQLType`, `OutputType`.

Names can be overridden with `#[graphql(name = "...")]` and
`#[graphql(rename_all = "...")]` (`camelCase`, `PascalCase`, `snake_case`,
`SCREAMING_SNAKE_CASE`, `lowercase`, `UPPERCASE`, `verbatim`).

## Compile-time SDL checks

Pass `schema = "schema/app.graphql"` (a file, directory, or list relative to
`Cargo.toml`) to any macro, or configure it once in `Cargo.toml`:

```toml
[package.metadata.artemis]
schema = "schema/app.graphql" # or ["a.graphql", "schema_dir/"]
```

At expansion time, `artemis-parser` checks type/field/argument existence
(with suggestions), list/nullability/scalar compatibility, `@key` presence
for entities, `Stream::Item` types for subscriptions and list streams,
derive field/value/member parity, and zero-cost `const` assertions on
user-defined `GraphQLType`s (`Value` / `OrderedMap<String, Value>` /
`ResolvedValue` act as wildcards, and `#[graphql(unchecked)]` opts out).
Schema files (and `Cargo.toml` when read) are tracked via `include_str!`.
