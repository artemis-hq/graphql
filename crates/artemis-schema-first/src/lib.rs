//! Schema-first proc macros for [`artemis-server`]: resolver and entity registration
//! with typed argument, parent and context extraction, derives for output
//! objects (`SimpleObject`), input objects, enums, scalars, unions and
//! interfaces, and compile-time checks against the SDL.
//!
//! The macros only generate calls a user could write by hand: every
//! expansion is plain calls into `artemis-server`'s public API
//! (`ServerBuilder::query`, `resolver`, `entity_loader`, `Ctx::arg`,
//! `input_field`, …), so the framework is fully usable without them, and
//! the server's startup verification still checks everything they
//! register.
//!
//! # Importing
//!
//! Depend on `artemis-schema-first` alongside `artemis-server` (the
//! expansions refer to `::artemis_server`):
//!
//! ```toml
//! [dependencies]
//! artemis-server = "0.2.0"
//! artemis-schema-first = "0.2.0"
//! ```
//!
//! ```ignore
//! use artemis_schema_first::{resolvers, Enum, InputObject, SimpleObject};
//! ```
//!
//! If `artemis-server` is renamed in your `Cargo.toml`, pass its path with
//! `crate = ...` (`#[resolvers(crate = ::my_server)]`,
//! `#[graphql(crate = ::my_server)]`).
//!
//! # Resolvers
//!
//! Put `#[resolvers]` on an inherent `impl` block and mark its functions:
//!
//! | Attribute | Registers | Builder call |
//! |---|---|---|
//! | `#[query]`, `#[query("name")]` | a field of the query root type | `query` |
//! | `#[mutation]`, `#[mutation("name")]` | a field of the mutation root type | `mutation` |
//! | `#[subscription]`, `#[subscription("name")]` | the subscribe resolver of a field of the subscription root type | `subscription` |
//! | `#[resolver(Type)]`, `#[resolver(Type.field)]`, `#[resolver("field")]` (inside `#[resolvers(Type)]`) | `Type.field` | `resolver` |
//! | `stream` on any of `#[query]`, `#[mutation]`, `#[resolver]`: `#[query(stream)]`, `#[resolver(Type.field, stream)]`, `#[resolver("field", stream)]` / `#[resolver(stream, "field")]` (inside `#[resolvers(Type)]`) | the list-stream resolver of a list field | `query` / `mutation` / `resolver` |
//! | `#[entity(Type)]` | a per-representation reference resolver | `entity` |
//! | `#[entity(Type, batch)]` | a batch reference resolver | `entity_batch` |
//! | `#[entity(Type, key = "field", loader = L)]` (or `key = ["a", "b"]`) on `#[resolvers]` impl or unit struct | a dataloader-backed reference resolver reading key field(s) directly (no function needed) | `entity_loader` / `entity_loader_named` (single key), or `entity_loader_with_key` / `entity_loader_named_with_key` (compound key) |
//! | `#[entity_key(Type, loader = L)]` on a function | a dataloader-backed reference resolver with custom key projection (`K` or `Option<K>`) | `entity_loader_with_key` / `entity_loader_named_with_key` (`loader_name = "..."`) |
//! | `#[entity(Type, from_representation)]` on `#[resolvers]` impl or unit struct | a representation passthrough (no lookup) | `entity_from_representation` |
//!
//! The field name defaults to the function name in camelCase
//! (`fn updated_at` → `updatedAt`); `#[resolvers(Product)]` gives
//! `#[resolver]`, `#[entity]` and `#[entity_key]` a default type (so
//! `#[entity(key = "sku", loader = L)]`, `#[entity(from_representation)]`,
//! `#[entity(batch)]` and `#[entity_key(loader = L)]` there mean that type,
//! and `#[resolver("fieldName")]` renames a field on that type). Each
//! argument is given once. The block implements
//! [`Registration`], so the whole block registers in one call:
//! `builder.register(MyResolvers)`. Methods may take `&self` (the value is
//! moved into an `Arc` shared by every request) and unmarked methods are
//! left alone.
//!
//! The same attributes work on free functions, which additionally get a
//! `register_<name>(ServerBuilder) -> ServerBuilder` function to pass to
//! `register` (several at once as a tuple).
//!
//! Functions may be sync or `async`; returning `Result<T, E>` routes `E`
//! through the server's error mapping (`E: Into<Error>`: any
//! `std::error::Error`, or `artemis_server::Error`), anything else is
//! returned as `Ok`. The success type converts with `IntoValue`.
//!
//! # List streams
//!
//! A list field can return its items as a stream (a *list-stream
//! resolver*): with `@stream` (incremental delivery) the first
//! `initialCount` items go in the initial result and every later item in
//! its own payload as the stream produces it; everywhere else the stream is
//! collected into the list. Add `stream` to the marker attribute:
//! `#[query(stream)]`, `#[query("name", stream)]`, `#[mutation(stream)]`,
//! `#[resolver(Product.reviews, stream)]` (`#[resolver(stream)]`,
//! `#[resolver("reviews", stream)]`, or `#[resolver(stream, "reviews")]` in
//! `#[resolvers(Product)]`: `stream` is a keyword, never a type name). The
//! function takes the same parameters as any resolver (arguments, data,
//! loaders, `#[parent]`, the context) and returns any `Stream + Send +
//! 'static`, or `Result<S, E>` to fail the field. Each item is one list
//! item: `T: IntoValue`, or `Result<T, E>` to end the list with a field
//! error (mapped by the server's error mapping). An `async fn` sets the
//! stream up asynchronously. As for subscriptions, the stream outlives the
//! call: a sync function borrowing data returns `impl Stream<Item = T> +
//! Send + use<>`.
//!
//! The expansion is `ServerBuilder::query`, `mutation` or `resolver`
//! (returning a stream). `#[query(stream)]` and `#[mutation(stream)]` name
//! the root type: the schema's when a schema path is given, else `Query` /
//! `Mutation`. With a schema path, the field must be a list and the items
//! (the `Item` of `impl Stream<Item = T>`, `Box<dyn Stream<Item = T>>`,
//! `BoxStream<'_, T>`, unwrapping `Result<T, E>`) must match its item
//! type, nullability included; without one, the server's startup
//! verification refuses `stream` on a field that is not a list
//! (`NOT_A_LIST_FIELD`).
//!
//! A field resolver (no `stream`) returning `impl Stream` is a compile
//! error that says what the field can do: a list field may stream its
//! items (add `stream`), a subscription root field takes
//! `#[subscription]`, and any other field returns one value.
//!
//! ```
//! use artemis_schema_first::resolvers;
//! use artemis_server::stream::{Stream, iter};
//! use artemis_server::{Request, Server};
//!
//! struct Numbers;
//!
//! #[resolvers]
//! impl Numbers {
//!     /// `{ numbers(to: 3) @stream(initialCount: 1) }` sends 1, then 2 and 3.
//!     #[query(stream)]
//!     fn numbers(to: i64) -> impl Stream<Item = i64> + Send + 'static {
//!         iter(1..=to)
//!     }
//! }
//!
//! let server = Server::builder()
//!     .sdl("type Query { numbers(to: Int!): [Int!]! }")
//!     .incremental_delivery(true)
//!     .register(Numbers)
//!     .build()
//!     .unwrap();
//!
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! let response = rt.block_on(server.execute(Request::new("{ numbers(to: 3) }")));
//! assert_eq!(response.to_json_string(), r#"{"data":{"numbers":[1,2,3]}}"#);
//! ```
//!
//! # Subscriptions
//!
//! A field of the subscription root type takes a *subscribe resolver*: it
//! runs once per subscription, with the field's arguments, data and
//! loaders, and returns the source stream whose items are the events.
//! `#[subscription]` registers one: the function takes the same
//! parameters as a `#[query]` (except `#[parent]`: there is no parent
//! value) and returns any `Stream + Send + 'static` (`impl Stream<Item =
//! T>`, a named stream type, a boxed stream), or `Result<S, E>` to refuse
//! the subscription with a request error. Each item is one event, executed
//! with the operation's selection set: `T: IntoValue`, or `Result<T, E>`
//! to end the subscription with that error. An `async fn` sets the stream
//! up asynchronously (connecting to a broker, say).
//!
//! The stream outlives the call, so it cannot borrow from the context: a
//! sync function taking `&T` parameters (`#[data] x: &T`, `&Ctx<'_>`)
//! returns `impl Stream<Item = T> + Send + use<>` (in edition 2024 an
//! `impl Trait` return type otherwise captures those borrows).
//!
//! To map each event before it is executed (with the event's own
//! dataloaders), register `ServerBuilder::subscription_event` for the
//! field. A `#[resolver]` on a subscription root field is refused (at
//! compile time with a schema path, pointing to `#[subscription]`;
//! otherwise by the server's startup verification).
//!
//! ```
//! use artemis_schema_first::resolvers;
//! use artemis_server::stream::{Stream, iter};
//! use artemis_server::Server;
//!
//! struct Clock;
//!
//! #[resolvers]
//! impl Clock {
//!     #[query]
//!     fn now() -> i64 { 0 }
//!
//!     /// `subscription { ticks(count: 3) }` sends 0, 1, 2.
//!     #[subscription]
//!     fn ticks(count: i64) -> Result<impl Stream<Item = i64> + Send + 'static, std::num::TryFromIntError> {
//!         let count = u32::try_from(count)?;
//!         Ok(iter(0..i64::from(count)))
//!     }
//! }
//!
//! let server = Server::builder()
//!     .sdl("type Query { now: Int! } type Subscription { ticks(count: Int!): Int! }")
//!     .register(Clock)
//!     .build()
//!     .unwrap();
//! ```
//!
//! ## Parameters
//!
//! | Parameter | Receives |
//! |---|---|
//! | `name: T` | GraphQL argument `name` (camelCased), converted with `FromValue`; `#[arg("gqlName")]` renames it |
//! | `#[data] x: &T`, `Option<&T>` | application or request data (`Ctx::data` / `Ctx::data_opt`) |
//! | `#[data] x: Arc<T>`, `Option<Arc<T>>`, `T`, `Option<T>` | the same, shared or cloned (usable in `async fn`; uses `Ctx::data_arc` / `Ctx::data_arc_opt`) |
//! | `data: ContextData` (with or without `#[data]` / `#[extract]`) | owned `'static` snapshot of request + app data (`Ctx::context_data`, usable in sync and `async fn`) |
//! | `#[extract] x: T`, `Option<T>` | custom extractor implementing `FromRequestCtx` (works across both resolvers and `#[entity]` functions), `FromCtx` (resolvers/subscriptions/streams), or `FromEntityCtx` (`#[entity]`), run synchronously before `async fn` starts |
//! | `#[local] x: &T`, `Option<&T>` | subtree local context (`Ctx::local` / `Ctx::local_opt`) |
//! | `#[local] x: Arc<T>`, `Option<Arc<T>>`, `T`, `Option<T>` | the same, shared or cloned (usable in `async fn`) |
//! | `local: &LocalContext` / `LocalContext` | the subtree `LocalContext` map (by value in `async fn`) |
//! | `loader: DataLoader<L>`, `#[loader("name")]` | this request's dataloader |
//! | `#[parent] p: &T`, `Arc<T>`, `T` | the typed parent struct (`T: TypedObject`, e.g. `#[derive(SimpleObject)]`); `&T` works in both sync and `async fn` |
//! | `#[parent] p: &Value`, `Value`, `T` | escape hatch: raw parent `Value`, or any `T: FromValue` |
//! | `#[parent("field")] f: T` | one field of the parent value (works on both `SimpleObject` and `Value::Object` parents) |
//! | `ctx: &Ctx<'_>` / `Ctx<'_>` | the context itself (sync resolvers) |
//!
//! In `#[entity]` and `#[entity_key]` functions, plain parameters are fields
//! of the representation (`#[field("field")]` renames them),
//! `#[rep] key: T` (or `#[rep] keys: Vec<T>` in `#[entity(batch)]`)
//! deserializes the whole representation via `FromRepresentation` (e.g.
//! `#[derive(Representation)]`), and `EntityCtx<'_>`, `Representation` (single)
//! or `Vec<Representation>` (batch) give raw access. A batch function takes its
//! keys as `Vec<K>`: `#[field("sku")] skus: Vec<String>` (or `#[field] sku: Vec<String>`) reads one
//! field of each representation, `#[rep] keys: Vec<K>` deserializes each
//! representation via `K: FromRepresentation` (with per-slot `BAD_USER_INPUT`
//! isolation for invalid items), while an unannotated `keys: Vec<K>` converts
//! each whole representation with `K: FromValue` (e.g. a
//! `#[derive(InputObject)]` struct for compound keys). When a dataloader's key
//! comes straight from `@key` field(s), put
//! `#[entity(Type, key = "sku", loader = L)]` (or `key = ["a", "b"]` for a
//! tuple key) directly on the `#[resolvers]` impl block (or a unit struct) —
//! no function needed. When a key needs conversion, filtering (`Option<K>`),
//! or a custom struct, put `#[entity_key(Type, loader = L)]` on a sync
//! function taking key fields, `#[rep] key: T`, and/or `&Representation`, and
//! returning `K` or `Option<K>`.
//! The context and the representation can be taken by reference any
//! number of times, or by value once.
//!
//! `async fn`s return a `'static` future, so they cannot borrow from the
//! context: take `Arc<T>` / owned data, `ContextData`, or a custom
//! `#[extract]` parameter instead of `&T` or `Ctx`.
//!
//! ## Custom extractors (`#[extract]`) and `ContextData`
//!
//! Implement `artemis_server::FromRequestCtx` once on any owned domain context
//! type — such as a parsed market context, tenant, or authenticated user — and
//! take it with `#[extract]` across sync and `async fn` resolvers,
//! subscriptions, list streams, and `#[entity]` / `#[entity(batch)]` functions.
//! (For direct `ctx.extract()` calls or `FromCtx` / `FromEntityCtx` bounds,
//! also invoke `artemis_server::impl_from_request_ctx!(MyType);`. Use
//! `FromCtx` or `FromEntityCtx` directly only when you need context-specific
//! APIs such as arguments, parent, or representation metadata.) Extraction runs
//! synchronously against `&Ctx<'_>` or `&EntityCtx<'_>` *before* the `async`
//! future starts, so the future remains `'static` with zero lifetime issues
//! and extraction errors short-circuit before polling:
//!
//! - `#[extract] market: MarketContext` calls
//!   `MarketContext::from_request_ctx(&ctx)?` (or `from_ctx` /
//!   `from_entity_ctx` when implemented, which take precedence) and propagates
//!   any `Error` (public or mapped) as a GraphQL field error.
//! - `#[extract] market: Option<MarketContext>` calls
//!   `MarketContext::from_request_ctx_opt(&ctx)?` (or `from_ctx_opt` /
//!   `from_entity_ctx_opt`). By default, `from_request_ctx_opt` turns any `Err`
//!   into `Ok(None)`; override it when absence (`Ok(None)`) should be
//!   distinguished from invalid input (`Err(_)`).
//! - For helpers that inspect several request/app data entries directly, take
//!   `data: ContextData` by value (bare or with `#[extract]`). `ContextData`
//!   is `'static` (it shares the stored values, never cloning them), and exposes `data`, `data_opt`,
//!   `data_arc`, `data_arc_opt`, `request_extensions`, and cancellation helpers.
//!
//! ```
//! use artemis_schema_first::resolvers;
//! use artemis_server::{ContextData, Error, FromRequestCtx, Request, RequestCtx, Server};
//!
//! struct RequestHeaders { market: String }
//!
//! #[derive(Clone, Debug)]
//! struct MarketContext { market: String }
//!
//! impl FromRequestCtx for MarketContext {
//!     fn from_request_ctx(ctx: &impl RequestCtx) -> Result<Self, Error> {
//!         let headers = ctx.data_opt::<RequestHeaders>()
//!             .ok_or_else(|| Error::new("missing market header").with_code("BAD_USER_INPUT"))?;
//!         Ok(Self { market: headers.market.clone() })
//!     }
//! }
//!
//! struct Api;
//!
//! #[resolvers]
//! impl Api {
//!     #[query]
//!     fn sync_market(#[extract] market: MarketContext) -> String {
//!         market.market
//!     }
//!
//!     #[query]
//!     async fn async_market(#[extract] market: MarketContext) -> String {
//!         market.market
//!     }
//!
//!     #[query]
//!     async fn maybe_market(#[extract] market: Option<MarketContext>) -> Option<String> {
//!         market.map(|m| m.market)
//!     }
//!
//!     #[query]
//!     async fn via_context_data(data: ContextData) -> Option<String> {
//!         data.data_opt::<RequestHeaders>().map(|h| h.market.clone())
//!     }
//! }
//!
//! let server = Server::builder()
//!     .sdl("type Query { syncMarket: String! asyncMarket: String! maybeMarket: String viaContextData: String }")
//!     .register(Api)
//!     .build()
//!     .unwrap();
//!
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! let resp = rt.block_on(server.execute(
//!     Request::new("{ syncMarket asyncMarket maybeMarket viaContextData }")
//!         .data(RequestHeaders { market: "US".into() }),
//! ));
//! assert_eq!(
//!     resp.to_json_string(),
//!     r#"{"data":{"syncMarket":"US","asyncMarket":"US","maybeMarket":"US","viaContextData":"US"}}"#,
//! );
//! let missing = rt.block_on(server.execute(Request::new("{ maybeMarket viaContextData }")));
//! assert_eq!(
//!     missing.to_json_string(),
//!     r#"{"data":{"maybeMarket":null,"viaContextData":null}}"#,
//! );
//! ```
//!
//! # Derives
//!
//! All six schema-metadata derives here (`SimpleObject`, `InputObject`, `Enum`,
//! `Scalar`, `Union`, `Interface`) are the single unified derives shared across
//! all Artemis tiers — `artemis-code-first` re-exports these exact macros
//! alongside [`Representation`] (`FromRepresentation` for Apollo Federation
//! `_entities` representations). Each schema-metadata derive emits both the
//! `artemis-server` value conversions and `artemis_server::schema` metadata
//! (`GraphQLType`, `OutputType`, `InputType`), so a type derived once works in
//! runtime closures, `#[resolvers]`, `artemis-codegenerator`
//! (`Config::map_type`), and `artemis_code_first::Schema` without needing a
//! dependency on `artemis-code-first`.
//!
//! - [`SimpleObject`] (structs with named fields): `TypedObject`, `IntoValue`,
//!   `AsFieldValue`, `GraphQLType`, and `OutputType` so the struct can be
//!   returned directly from resolvers, streams, `WithLocal<T>`, and
//!   dataloaders, read back in child resolvers via `#[parent] p: &T` or
//!   `ctx.parent::<T>()`, and registered in a code-first schema. Fields are
//!   camelCased by default; `#[graphql(skip)]` hides Rust-only fields from
//!   GraphQL responses and schema metadata while keeping them accessible on
//!   the typed parent; `#[graphql(unchecked)]` opts a field out of compile-time
//!   `GraphQLType` checking (the field is still serialized, but is left out of
//!   `GraphQLType` schema metadata, so a code-first schema does not expose
//!   it); `#[graphql(resolvers = "a")]` (or
//!   `resolvers = ["a", "b"]`) declares SDL fields served by field resolvers
//!   when compile-time SDL checking is enabled; `#[graphql(complex)]` invokes
//!   a same-crate `#[object(complex)] impl Self`; federation directives such as
//!   `#[graphql(key = "sku")]`, `shareable`, `tag = "..."`, `inaccessible`
//!   populate schema metadata.
//! - [`InputObject`] (structs with named fields): `FromValue` (for `Self` and
//!   `Box<Self>`), `GraphQLType`, and `InputType` reading each field
//!   (camelCased) with `input_field`; `Option` fields are optional,
//!   `#[graphql(default)]` / `#[graphql(default = expr)]` fill absent fields,
//!   `#[graphql(default_sdl = "...")]` sets an explicit SDL constant default,
//!   `#[graphql(one_of)]` attaches `@oneOf`, `#[graphql(unchecked)]` opts a
//!   field out of compile-time `GraphQLType` checking (it is still read, but is
//!   left out of `GraphQLType` schema metadata, so a code-first schema does not
//!   expose it), and `#[graphql(skip)]`
//!   always uses `Default::default()` (omitted from GraphQL input and schema
//!   metadata; takes neither `default`, `default_sdl`, `name`, `unchecked`,
//!   nor directives).
//! - [`Representation`] (structs with named fields): `FromRepresentation` for
//!   typed Apollo Federation `_entities` extraction, ignoring `"__typename"`
//!   and unknown `@requires` / extra `@key` fields by default (opt in to
//!   strictness with `#[graphql(deny_unknown_fields)]`). Supports `name`,
//!   `rename_all` (default `camelCase`), `crate`, field `name`, `default`,
//!   `default = expr`, `typename` (bind `__typename`), and `skip`
//!   (`Default::default()`).
//! - [`Enum`] (unit-only enums): `FromValue`, `IntoValue`, `AsFieldValue`,
//!   `GraphQLType`, `InputType`, and `OutputType`; values are
//!   `SCREAMING_SNAKE_CASE` (`InStock` → `IN_STOCK`), one per variant.
//! - [`Scalar`] (single-field newtypes, or any struct with `#[graphql(custom)]`
//!   or `#[graphql(to_value = ..., from_value = ...)]`): `FromValue` (omitted
//!   with `#[graphql(output_only)]`), `IntoValue`, `AsFieldValue`,
//!   `TakeFieldValue`, `GraphQLType`, `InputType` (omitted with
//!   `#[graphql(output_only)]`), and `OutputType`; with
//!   `#[graphql(coercer = MyCoercer)]`, `#[graphql(serialize = f, parse = g)]`,
//!   or `#[graphql(custom)]` (implementing `artemis_server::CustomScalar`),
//!   emits `register_scalar` (for schema-first `ServerBuilder::register`) and
//!   registers the coercer automatically when used in a code-first schema.
//! - [`Union`] (enums of single-field tuple variants `Variant(MemberType)`):
//!   `IntoValue` (for `Self` and `Box<Self>`, preserving concrete `__typename`
//!   for both `TypedObject` and `Value::Object` members), `GraphQLType`, and
//!   `OutputType`. With a schema path, verifies the type is a `union` in the
//!   SDL and that every variant's inner type is a member of that union.
//! - [`Interface`] (enums of single-field tuple variants `Variant(ImplType)`):
//!   `IntoValue` (for `Self` and `Box<Self>`, preserving concrete `__typename`),
//!   `GraphQLType`, and `OutputType`. With a schema path, verifies the type is
//!   an `interface` in the SDL, that every variant's inner type is an object
//!   type implementing that interface, and (when `#[graphql(field(...))]`
//!   declarations are present) that declared interface fields and arguments
//!   match the SDL.
//!
//! Names are overridable with `#[graphql(name = "...")]` (type, field,
//! variant) and `#[graphql(rename_all = "...")]` (`camelCase`,
//! `PascalCase`, `snake_case`, `SCREAMING_SNAKE_CASE`, `lowercase`,
//! `UPPERCASE`, `verbatim`). Rust `///` doc comments and `#[deprecated]`
//! populate GraphQL descriptions and `@deprecated` in schema metadata (in
//! schema-first mode, the SDL remains the source of truth).
//!
//! # Compile-time SDL checks
//!
//! Give a macro the schema — `#[resolvers(schema = "schema/app.graphql")]`,
//! `#[query(schema = ...)]`, `#[graphql(schema = ...)]`, a path or a list
//! of files and directories relative to the crate's `Cargo.toml` — or set
//! it once for the crate:
//!
//! ```toml
//! [package.metadata.artemis]
//! schema = "schema/app.graphql"   # or ["a.graphql", "schema_dir/"]
//! # or, multi-line (comments and a trailing comma are fine):
//! # schema = [
//! #     "schema/globals.graphqls",
//! #     'schema/subgraph/',
//! # ]
//! ```
//!
//! The SDL is then parsed at expansion time with `artemis-parser`, and
//! these are compile errors, spanned on the offending Rust tokens:
//!
//! - an unknown type or field (with "did you mean" suggestions), a
//!   resolver on a non-object type or on the subscription root, an
//!   `#[entity]` type without `@key`, a `#[subscription]` for a field the
//!   subscription root does not have (or a schema without one), `stream`
//!   on a field that is not a list;
//! - an unknown argument, a missing required argument (unless the
//!   function takes `Ctx` and may read it itself), an unknown
//!   representation field;
//! - argument / input field / return types that cannot match:
//!   `Option` for a non-null field, a non-`Option` for a nullable argument
//!   without a default, `Vec` against a non-list and vice versa, and
//!   primitives against the wrong scalar kind (`String` for `Int`, `Id` for
//!   `String`, integer widths outside `i32`/`i64`/`u32`/`u64`/`usize`, a
//!   primitive for an object, enum or input type — see
//!   [`artemis-server`'s built-in scalar mapping][scalar-mapping]); for a
//!   `#[subscription]`, the events (the `Item` of `impl Stream<Item = T>`,
//!   `Box<dyn Stream<Item = T>>`, `BoxStream<'_, T>`, unwrapping
//!   `Result<T, E>`) against the field's type, and for a list-stream
//!   resolver the items against the list's item type;
//! - derive mismatches: an output object (`SimpleObject`) field missing from
//!   the SDL, matching an SDL field that takes arguments, having the wrong
//!   type/nullability/list-ness, or missing an SDL field not listed in
//!   `#[graphql(resolvers = ...)]`; an input object field or enum value missing
//!   from the SDL, a required input field or an enum value without a Rust
//!   counterpart, a union variant whose inner type is not a member of the SDL
//!   union, an interface variant whose inner type does not implement the SDL
//!   interface (or a `field(...)` declaration that does not match the SDL), or
//!   a type of the wrong kind;
//! - user-defined Rust types and custom scalars: zero-cost `const` assertions
//!   verify both input/output direction (`OutputType` / `InputType`) and the
//!   GraphQL type name (`GraphQLType::SDL_TYPE_NAME`), catching mismatches such
//!   as `DateTime` where SDL expects `Decimal`, returning `Book` for an
//!   `Author!` field, passing `WrongInput` for `BookFilter!`, or using an
//!   output-only scalar in an input position.
//!
//! `artemis_server::Value` (and `OrderedMap<String, Value>`, plus
//! `ResolvedValue` in output positions) acts as a wildcard and always passes;
//! for custom `IntoValue` / `FromValue` types that do not implement
//! `GraphQLType`, put `#[graphql(unchecked)]` on the field, parameter, or
//! resolver function to opt out. When no schema path is configured, no
//! `const` assertions are emitted for resolvers and the server's startup
//! verification remains the safety net. Schema files, and
//! `Cargo.toml` when the macro read its `[package.metadata.artemis]`
//! (found or not), are `include_str!`ed by the expansion so Cargo re-runs
//! the macros when they change. A file *added* to a schema directory is
//! only picked up when something tracked changes (proc macros cannot
//! track a directory on stable Rust). `schema = ...` needs
//! `CARGO_MANIFEST_DIR` (set by Cargo) to resolve its paths.
//!
//! When a macro reports an error, the item is still emitted (without the
//! parameter attributes) together with its `register_*` function, its
//! `Registration` impl or a placeholder `FromValue` / `IntoValue` impl, so
//! that the macro's own errors are the only ones.
//!
//! # Example
//!
//! ```
//! use std::sync::Arc;
//! use artemis_schema_first::{Enum, InputObject, SimpleObject, resolvers};
//! use artemis_server::{Request, Server};
//!
//! #[derive(Enum, Clone, Copy, PartialEq)]
//! enum Shelf { Top, Bottom }
//!
//! #[derive(InputObject)]
//! struct BookFilter {
//!     shelf: Option<Shelf>,
//!     #[graphql(default = 10)]
//!     limit: usize,
//! }
//!
//! #[derive(SimpleObject, Clone)]
//! struct Book {
//!     title: String,
//!     shelf: Shelf,
//!     #[graphql(skip)]
//!     author: String,
//! }
//!
//! struct Library { books: Vec<Book> }
//!
//! struct LibraryResolvers;
//!
//! #[resolvers]
//! impl LibraryResolvers {
//!     #[query]
//!     fn books(filter: Option<BookFilter>, #[data] library: &Library) -> Vec<Book> {
//!         let (shelf, limit) = filter.map_or((None, 10), |f| (f.shelf, f.limit));
//!         library.books.iter()
//!             .filter(|b| shelf.is_none_or(|want| b.shelf == want))
//!             .take(limit)
//!             .cloned()
//!             .collect()
//!     }
//!
//!     #[resolver(Book)]
//!     fn byline(#[parent] book: &Book) -> String {
//!         format!("{} by {}", book.title, book.author)
//!     }
//!
//!     #[query]
//!     async fn shelf_of(title: String, #[data] library: Arc<Library>) -> Option<Shelf> {
//!         library.books.iter().find(|b| b.title == title).map(|b| b.shelf)
//!     }
//! }
//!
//! let server = Server::builder()
//!     .sdl(r#"
//!         enum Shelf { TOP BOTTOM }
//!         input BookFilter { shelf: Shelf limit: Int }
//!         type Book { title: String! shelf: Shelf! byline: String! }
//!         type Query { books(filter: BookFilter): [Book!]! shelfOf(title: String!): Shelf }
//!     "#)
//!     .app_data(Library {
//!         books: vec![
//!             Book { title: "Dune".into(), shelf: Shelf::Top, author: "Frank Herbert".into() },
//!             Book { title: "Emma".into(), shelf: Shelf::Bottom, author: "Jane Austen".into() },
//!         ],
//!     })
//!     .register(LibraryResolvers)
//!     .build()
//!     .unwrap();
//!
//! let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
//! let response = rt.block_on(server.execute(Request::new(
//!     r#"{ books(filter: { shelf: BOTTOM }) { title byline } shelfOf(title: "Dune") }"#,
//! )));
//! assert!(response.errors.is_empty(), "{:?}", response.errors);
//! assert_eq!(
//!     response.data.unwrap().to_json_string(),
//!     r#"{"books":[{"title":"Emma","byline":"Emma by Jane Austen"}],"shelfOf":"TOP"}"#,
//! );
//! ```
//!
//! [`artemis-server`]: https://docs.rs/artemis-server
//! [`Registration`]: https://docs.rs/artemis-server/latest/artemis_server/trait.Registration.html
//! [scalar-mapping]: https://docs.rs/artemis-server/latest/artemis_server/#built-in-scalar-mapping

use proc_macro::TokenStream;

/// Register the marked functions of an inherent `impl` block and implement
/// `artemis_server::Registration` for its type.
///
/// Arguments (all optional): a default type for `#[resolver]` /
/// `#[entity]` methods, `schema = "path"` for compile-time SDL checks, and
/// `crate = path` for a renamed `artemis-server`. See the [crate
/// documentation](crate) for the method attributes and parameter roles.
///
/// ```
/// use artemis_schema_first::resolvers;
/// use artemis_server::{Request, Server};
///
/// struct Greeter { greeting: String }
///
/// #[resolvers]
/// impl Greeter {
///     #[query]
///     fn hello(&self, name: Option<String>) -> String {
///         format!("{}, {}!", self.greeting, name.as_deref().unwrap_or("world"))
///     }
/// }
///
/// let server = Server::builder()
///     .sdl("type Query { hello(name: String): String! }")
///     .register(Greeter { greeting: "Hi".into() })
///     .build()
///     .unwrap();
/// # let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// # let response = rt.block_on(server.execute(Request::new("{ hello }")));
/// # assert_eq!(response.data.unwrap().to_json_string(), r#"{"hello":"Hi, world!"}"#);
/// ```
#[proc_macro_attribute]
pub fn resolvers(attr: TokenStream, item: TokenStream) -> TokenStream {
    artemis_macros_impl::resolvers(attr.into(), item.into()).into()
}

/// Register a function as the resolver of a field of the query root type;
/// on a free function this also defines `register_<name>`. With `stream`
/// (`#[query(stream)]`, `#[query("name", stream)]`) the function returns a
/// stream of a list field's items (see the [crate
/// documentation](crate#list-streams)).
///
/// ```
/// use artemis_schema_first::query;
/// use artemis_server::Server;
///
/// #[query]
/// fn add(a: i32, b: i32) -> i32 { a + b }
///
/// #[query("double")]
/// async fn twice(n: i32) -> Result<i32, std::num::TryFromIntError> {
///     i32::try_from(i64::from(n) * 2)
/// }
///
/// let server = Server::builder()
///     .sdl("type Query { add(a: Int!, b: Int!): Int! double(n: Int!): Int! }")
///     .register((register_add, register_twice))
///     .build()
///     .unwrap();
/// ```
#[proc_macro_attribute]
pub fn query(attr: TokenStream, item: TokenStream) -> TokenStream {
    artemis_macros_impl::query(attr.into(), item.into()).into()
}

/// Register a function as the resolver of a field of the mutation root
/// type; on a free function this also defines `register_<name>`.
///
/// ```
/// use std::sync::atomic::{AtomicI64, Ordering};
/// use artemis_schema_first::{mutation, query};
/// use artemis_server::Server;
///
/// #[query]
/// fn count(#[data] counter: &AtomicI64) -> i64 { counter.load(Ordering::SeqCst) }
///
/// #[mutation]
/// fn increment(by: i64, #[data] counter: &AtomicI64) -> i64 {
///     counter.fetch_add(by, Ordering::SeqCst) + by
/// }
///
/// let server = Server::builder()
///     .sdl("type Query { count: Int! } type Mutation { increment(by: Int!): Int! }")
///     .app_data(AtomicI64::new(0))
///     .register((register_count, register_increment))
///     .build()
///     .unwrap();
/// ```
#[proc_macro_attribute]
pub fn mutation(attr: TokenStream, item: TokenStream) -> TokenStream {
    artemis_macros_impl::mutation(attr.into(), item.into()).into()
}

/// Register a function as the subscribe resolver of a field of the
/// subscription root type: it returns the subscription's source stream
/// (each item is an event, executed with the operation's selection set). On
/// a free function this also defines `register_<name>`. See the [crate
/// documentation](crate#subscriptions).
///
/// ```
/// use artemis_schema_first::{query, subscription};
/// use artemis_server::stream::{Stream, iter};
/// use artemis_server::{Request, Server};
///
/// #[query]
/// fn ok() -> bool { true }
///
/// #[subscription("countdown")]
/// async fn count_down(from: i32) -> impl Stream<Item = i32> + Send + 'static {
///     iter((0..=from).rev())
/// }
///
/// let server = Server::builder()
///     .sdl("type Query { ok: Boolean! } type Subscription { countdown(from: Int!): Int! }")
///     .register((register_ok, register_count_down))
///     .build()
///     .unwrap();
///
/// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// let events: Vec<String> = rt.block_on(async {
///     let mut stream = server
///         .subscribe(Request::new("subscription { countdown(from: 2) }"))
///         .await
///         .unwrap();
///     let mut out = Vec::new();
///     while let Some(response) = stream.next().await {
///         out.push(response.data.unwrap().to_json_string());
///     }
///     out
/// });
/// assert_eq!(events, [r#"{"countdown":2}"#, r#"{"countdown":1}"#, r#"{"countdown":0}"#]);
/// ```
#[proc_macro_attribute]
pub fn subscription(attr: TokenStream, item: TokenStream) -> TokenStream {
    artemis_macros_impl::subscription(attr.into(), item.into()).into()
}

/// Register a function as the resolver of `Type.field`:
/// `#[resolver(Type.field)]`, `#[resolver(Type)]` (field named after the
/// function), or `#[resolver("field")]` inside `#[resolvers(Type)]`; on a free
/// function this also defines `register_<name>`. With `stream`
/// (`#[resolver(Shelf.books, stream)]`) it is the list-stream resolver of a
/// list field: the function returns a stream of its items (see the [crate
/// documentation](crate#list-streams)).
///
/// ```
/// use artemis_schema_first::{query, resolver};
/// use artemis_server::{Server, Value};
///
/// #[query]
/// fn me() -> Value {
///     Value::object([("firstName", Value::from("Ada")), ("lastName", Value::from("Lovelace"))])
/// }
///
/// #[resolver(User)]
/// fn full_name(#[parent("firstName")] first: String, #[parent("lastName")] last: String) -> String {
///     format!("{first} {last}")
/// }
///
/// let server = Server::builder()
///     .sdl("type Query { me: User! } type User { firstName: String! lastName: String! fullName: String! }")
///     .register((register_me, register_full_name))
///     .build()
///     .unwrap();
/// ```
///
/// A list-stream resolver of a field with a parent, set up asynchronously:
///
/// ```
/// use std::sync::Arc;
/// use artemis_schema_first::{query, resolver};
/// use artemis_server::stream::{Stream, iter};
/// use artemis_server::{Request, Server, Value};
///
/// struct Catalog { books: Vec<(&'static str, &'static str)> }
///
/// #[query]
/// fn shelf() -> Value { Value::object([("label", Value::from("A"))]) }
///
/// #[resolver(Shelf.books, stream)]
/// async fn shelf_books(
///     #[parent("label")] label: String,
///     #[data] catalog: Arc<Catalog>,
/// ) -> impl Stream<Item = String> + Send + 'static {
///     let titles: Vec<String> = catalog.books.iter()
///         .filter(|(shelf, _)| *shelf == label)
///         .map(|(_, title)| (*title).to_owned())
///         .collect();
///     iter(titles)
/// }
///
/// let server = Server::builder()
///     .sdl("type Query { shelf: Shelf! } type Shelf { label: String! books: [String!]! }")
///     .app_data(Catalog { books: vec![("A", "Dune"), ("B", "Emma"), ("A", "Ulysses")] })
///     .register((register_shelf, register_shelf_books))
///     .build()
///     .unwrap();
/// # let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// # let response = rt.block_on(server.execute(Request::new("{ shelf { books } }")));
/// # assert_eq!(response.to_json_string(), r#"{"data":{"shelf":{"books":["Dune","Ulysses"]}}}"#);
/// ```
#[proc_macro_attribute]
pub fn resolver(attr: TokenStream, item: TokenStream) -> TokenStream {
    artemis_macros_impl::resolver(attr.into(), item.into()).into()
}

/// Register a federation reference resolver for an entity type.
///
/// Forms on a function (returning the resolved entity or entities):
/// - `#[entity(Type)]` — one representation per call, sync or async (`entity`)
/// - `#[entity(Type, batch)]` — every representation of a request at once (`entity_batch`)
///
/// Declarative forms on a `#[resolvers]` impl block (below `#[resolvers]`) or
/// a standalone unit struct (no function needed):
/// - `#[entity(Type, key = "sku", loader = L)]` (or `key = ["a", "b"]`, with
///   optional `loader_name = "..."`) — backed by this request's `DataLoader<L>`,
///   reading the key field(s) directly into `L::Key` (`entity_loader` /
///   `entity_loader_named` for a single key, or `entity_loader_with_key` /
///   `entity_loader_named_with_key` for compound keys)
/// - `#[entity(Type, from_representation)]` — the representation itself is the
///   entity (`entity_from_representation`)
///
/// When a dataloader key needs conversion, filtering (`Option<L::Key>`), or a
/// custom struct, use [`#[entity_key]`](macro@entity_key) on a function instead.
///
/// On a free function this defines `register_<name>`; on a unit struct it
/// implements `artemis_server::Registration`.
///
/// ```
/// use artemis_schema_first::{entity, query};
/// use artemis_server::{Server, Value};
///
/// #[query]
/// fn ping() -> bool { true }
///
/// #[entity(User)]
/// fn user(id: String) -> Option<Value> {
///     (id != "0").then(|| Value::object([("id", Value::from(id)), ("name", Value::from("Ada"))]))
/// }
///
/// let server = Server::builder()
///     .sdl(r#"
///         extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
///         type Query { ping: Boolean }
///         type User @key(fields: "id") { id: ID! name: String! }
///     "#)
///     .register((register_ping, register_user))
///     .build()
///     .unwrap();
/// ```
#[proc_macro_attribute]
pub fn entity(attr: TokenStream, item: TokenStream) -> TokenStream {
    artemis_macros_impl::entity(attr.into(), item.into()).into()
}

/// Register a key-projection function for a dataloader-backed federation entity:
/// `#[entity_key(Type, loader = L)]` (with optional `loader_name = "..."`).
///
/// Use this when building the loader key needs logic — converting a field,
/// assembling a compound key struct, or returning `Option<K>` to reject
/// invalid representations with `BAD_USER_INPUT`. When `@key` field(s) map
/// directly to the loader's key, prefer the declarative
/// `#[entity(Type, key = "field", loader = L)]` on the `#[resolvers]` impl
/// block or a unit struct.
///
/// The function must be synchronous, take only key fields, `#[rep] key: T`
/// (`T: FromRepresentation`), and/or `&Representation`, and return `K` or
/// `Option<K>`. On a free function this also defines `register_<name>`.
///
/// ```
/// use std::collections::HashMap;
/// use artemis_dataloader::BatchLoader;
/// use artemis_schema_first::{entity_key, query};
/// use artemis_server::{Server, Value};
///
/// #[derive(Clone)]
/// struct UserLoader;
///
/// impl BatchLoader for UserLoader {
///     type Key = u64;
///     type Value = Value;
///     type Error = std::convert::Infallible;
///     async fn load_batch(&self, keys: &[u64]) -> Result<HashMap<u64, Value>, Self::Error> {
///         Ok(keys.iter().map(|&id| (id, Value::object([("id", Value::from(id.to_string()))]))).collect())
///     }
/// }
///
/// #[query]
/// fn ping() -> bool { true }
///
/// #[entity_key(User, loader = UserLoader)]
/// fn user_key(id: String) -> Option<u64> {
///     id.parse().ok()
/// }
///
/// let server = Server::builder()
///     .sdl(r#"
///         extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
///         type Query { ping: Boolean }
///         type User @key(fields: "id") { id: ID! }
///     "#)
///     .loader(UserLoader)
///     .register((register_ping, register_user_key))
///     .build()
///     .unwrap();
/// ```
#[proc_macro_attribute]
pub fn entity_key(attr: TokenStream, item: TokenStream) -> TokenStream {
    artemis_macros_impl::entity_key(attr.into(), item.into()).into()
}

/// Derive `TypedObject`, `IntoValue`, `AsFieldValue`, `GraphQLType`, and
/// `OutputType` for a struct with named fields representing a GraphQL output
/// object.
///
/// Re-exported identically by `artemis-code-first`. When a schema path is
/// configured (`#[graphql(schema = "...")]` or
/// `[package.metadata.artemis] schema`), every visible field is checked against
/// the SDL object type at compile time (unknown fields, missing fields without
/// resolvers, fields with arguments, wrong types, wrong nullability).
///
/// Use `#[graphql(skip)]` for Rust-only fields carried on the parent struct
/// for child resolvers that must never reach a response or schema,
/// `#[graphql(resolvers = "field")]` (or `#[graphql(resolvers = ["a", "b"])]`)
/// for SDL fields served by registered field resolvers, `#[graphql(complex)]`
/// when a same-crate `#[object(complex)] impl Self` provides computed fields or
/// entities, and federation directives like `#[graphql(key = "sku")]` for
/// code-first schema metadata.
///
/// ```
/// use artemis_schema_first::SimpleObject;
/// use artemis_server::{Request, Server};
///
/// #[derive(SimpleObject)]
/// #[graphql(resolvers = "byline")]
/// struct Book {
///     id: String,
///     title: String,
///     #[graphql(skip)]
///     author_name: String,
/// }
///
/// let server = Server::builder()
///     .sdl("type Query { book: Book! } type Book { id: ID! title: String! byline: String! }")
///     .query("book", |_| Ok(Book {
///         id: "1".into(),
///         title: "Dune".into(),
///         author_name: "Frank Herbert".into(),
///     }))
///     .resolver("Book", "byline", |ctx| {
///         let book = ctx.parent::<Book>()?;
///         Ok(format!("{} by {}", book.title, book.author_name))
///     })
///     .build()
///     .unwrap();
///
/// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// let resp = rt.block_on(server.execute(Request::new("{ book { id title byline } }")));
/// assert_eq!(resp.to_json_string(), r#"{"data":{"book":{"id":"1","title":"Dune","byline":"Dune by Frank Herbert"}}}"#);
/// ```
#[proc_macro_derive(SimpleObject, attributes(graphql))]
pub fn derive_simple_object(item: TokenStream) -> TokenStream {
    artemis_macros_impl::derive_simple_object(item.into()).into()
}

/// Derive `FromValue`, `GraphQLType`, and `InputType` for a struct with named
/// fields read from a GraphQL input object (re-exported identically by
/// `artemis-code-first`).
///
/// ```
/// use artemis_schema_first::InputObject;
/// use artemis_server::{FromValue, Value};
///
/// #[derive(InputObject)]
/// #[graphql(name = "RangeInput")]
/// struct Range {
///     from_value: i64,
///     to_value: Option<i64>,
///     #[graphql(default = 1)]
///     step: i64,
/// }
///
/// let range = Range::from_value(&Value::object([("fromValue", Value::Int(3))])).unwrap();
/// assert_eq!((range.from_value, range.to_value, range.step), (3, None, 1));
/// ```
#[proc_macro_derive(InputObject, attributes(graphql))]
pub fn derive_input_object(item: TokenStream) -> TokenStream {
    artemis_macros_impl::derive_input_object(item.into()).into()
}

/// Derive `FromRepresentation` for a struct with named fields deserialized
/// from an Apollo Federation `_entities` `Representation`.
///
/// Unlike `InputObject`, `"__typename"` and extra fields (such as `@requires`
/// fields or fields from wider `@key` directives) are ignored by default; add
/// `#[graphql(deny_unknown_fields)]` to reject unknown fields. Missing or
/// malformed fields return structured `BAD_USER_INPUT` errors naming the
/// GraphQL type and dotted field path.
///
/// Supported attributes:
/// - Container: `name = "..."`, `rename_all = "..."` (default `camelCase`),
///   `crate = ...`, `deny_unknown_fields`.
/// - Field: `name = "..."`, `default`, `default = expr`, `typename` (bind
///   `__typename` via `From<&str>`), `skip` (`Default::default()`).
///
/// ```
/// use artemis_schema_first::{InputObject, Representation as DeriveRep};
/// use artemis_server::{FromRepresentation, Representation, Value};
///
/// #[derive(InputObject, Debug, PartialEq)]
/// struct MarketContext {
///     country: String,
/// }
///
/// #[derive(DeriveRep, Debug, PartialEq)]
/// struct VariantKey {
///     #[graphql(typename)]
///     typename: String,
///     internal_sku: String,
///     #[graphql(name = "sku")]
///     external_sku: Option<String>,
///     market_context: Option<MarketContext>,
///     #[graphql(default)]
///     tags: Vec<String>,
/// }
///
/// let rep = Representation::new(Value::object([
///     ("__typename", Value::from("ProductVariant")),
///     ("internalSku", Value::from("INT-1")),
///     ("marketContext", Value::object([("country", Value::from("US"))])),
///     ("extraRequires", Value::Int(7)),
/// ])).unwrap();
/// let key = VariantKey::from_representation(&rep).unwrap();
/// assert_eq!(key.typename, "ProductVariant");
/// assert_eq!(key.internal_sku, "INT-1");
/// assert_eq!(key.external_sku, None);
/// assert_eq!(key.market_context.unwrap().country, "US");
/// assert!(key.tags.is_empty());
/// ```
#[proc_macro_derive(Representation, attributes(graphql))]
pub fn derive_representation(item: TokenStream) -> TokenStream {
    artemis_macros_impl::derive_representation(item.into()).into()
}

/// Derive `FromValue`, `IntoValue`, `AsFieldValue`, `GraphQLType`, `InputType`,
/// and `OutputType` for a unit-only enum mapped to a GraphQL enum (re-exported
/// identically by `artemis-code-first`).
///
/// ```
/// use artemis_schema_first::Enum;
/// use artemis_server::{FromValue, IntoValue, Value};
///
/// #[derive(Enum, Debug, PartialEq)]
/// enum Status {
///     InStock,
///     #[graphql(name = "GONE")]
///     SoldOut,
/// }
///
/// assert_eq!(Status::InStock.into_value(), Value::Enum("IN_STOCK".into()));
/// assert_eq!(Status::from_value(&Value::Enum("GONE".into())).unwrap(), Status::SoldOut);
/// ```
#[proc_macro_derive(Enum, attributes(graphql))]
pub fn derive_enum(item: TokenStream) -> TokenStream {
    artemis_macros_impl::derive_enum(item.into()).into()
}

/// Derive `FromValue` (unless `output_only`), `IntoValue`, `AsFieldValue`,
/// `TakeFieldValue`, `GraphQLType`, `InputType` (unless `output_only`), and
/// `OutputType` for a custom GraphQL scalar (re-exported identically by
/// `artemis-code-first`).
///
/// Supported `#[graphql(...)]` options:
/// - `name = "GraphQLName"`: override the GraphQL scalar name.
/// - `coercer = MyCoercer`: register a `ScalarCoercer` implementation via
///   `ServerBuilder::scalar_impl` (supports custom `parse_literal`,
///   `parse_value`, and `serialize`); mutually exclusive with `serialize` /
///   `parse` and `custom`.
/// - `serialize = f, parse = g`: register two closure coercers via
///   `ServerBuilder::scalar`.
/// - `output_only`: omit `InputType` and `FromValue` so using the scalar in an
///   input position fails at compile time.
/// - `custom`: delegate `NAME`, value conversions, and `coercer()` to
///   `artemis_server::CustomScalar` (works on any struct wrapping third-party
///   types).
/// - `to_value = f, from_value = g` (or `output_only, to_value = f`): inline
///   value conversion functions `fn(&Self) -> Value` and
///   `fn(&Value) -> Result<Self, Error>` for structs wrapping third-party
///   types.
///
/// ```
/// use artemis_schema_first::Scalar;
/// use artemis_server::{Error, FromValue, IntoValue, Value};
///
/// #[derive(Scalar, Debug, PartialEq)]
/// #[graphql(name = "Upper", serialize = upper, parse = upper)]
/// struct Upper(String);
///
/// fn upper(value: &Value) -> Result<Value, Error> {
///     value.as_str().map(|s| Value::from(s.to_uppercase())).ok_or_else(|| Error::new("not a string"))
/// }
///
/// assert_eq!(Upper::from_value(&Value::from("A")).unwrap(), Upper("A".into()));
/// assert_eq!(Upper("b".into()).into_value(), Value::from("b"));
/// let server = artemis_server::Server::builder()
///     .sdl("scalar Upper type Query { echo(v: Upper!): Upper! }")
///     .register(Upper::register_scalar)
///     .query("echo", |ctx| ctx.arg::<Upper>("v"))
///     .build()
///     .unwrap();
/// ```
///
/// An `#[graphql(output_only)]` scalar works in output positions and fails to
/// compile when used as a GraphQL input type:
///
/// ```compile_fail
/// use artemis_schema_first::{InputObject, Scalar};
///
/// #[derive(Scalar)]
/// #[graphql(output_only)]
/// struct RichText(String);
///
/// #[derive(InputObject)]
/// struct BadInput {
///     body: RichText,
/// }
/// ```
#[proc_macro_derive(Scalar, attributes(graphql))]
pub fn derive_scalar(item: TokenStream) -> TokenStream {
    artemis_macros_impl::derive_scalar(item.into()).into()
}

/// Derive `IntoValue` (for `Self` and `Box<Self>`), `GraphQLType`, and
/// `OutputType` for an enum of single-field tuple variants representing a
/// GraphQL union (re-exported identically by `artemis-code-first`).
///
/// When a schema path is configured (`#[graphql(schema = "...")]` or
/// `[package.metadata.artemis] schema`), verifies at compile time that the
/// type is a `union` in the SDL and that each variant's inner type is a member
/// of that union.
///
/// ```
/// use artemis_schema_first::{SimpleObject, Union};
/// use artemis_server::{Request, Server};
///
/// #[derive(SimpleObject)]
/// struct Book { title: String }
///
/// #[derive(SimpleObject)]
/// struct Author { name: String }
///
/// #[derive(Union)]
/// enum SearchResult {
///     Book(Book),
///     Author(Author),
/// }
///
/// let server = Server::builder()
///     .sdl("
///         type Query { search: [SearchResult!]! }
///         union SearchResult = Book | Author
///         type Book { title: String! }
///         type Author { name: String! }
///     ")
///     .query("search", |_| Ok(vec![
///         SearchResult::Book(Book { title: "Dune".into() }),
///         SearchResult::Author(Author { name: "Frank Herbert".into() }),
///     ]))
///     .build()
///     .unwrap();
///
/// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// let resp = rt.block_on(server.execute(Request::new(
///     "{ search { __typename ... on Book { title } ... on Author { name } } }"
/// )));
/// assert_eq!(
///     resp.to_json_string(),
///     r#"{"data":{"search":[{"__typename":"Book","title":"Dune"},{"__typename":"Author","name":"Frank Herbert"}]}}"#
/// );
/// ```
#[proc_macro_derive(Union, attributes(graphql))]
pub fn derive_union(item: TokenStream) -> TokenStream {
    artemis_macros_impl::derive_union(item.into()).into()
}

/// Derive `IntoValue` (for `Self` and `Box<Self>`), `GraphQLType`, and
/// `OutputType` for an enum of single-field tuple variants representing a
/// GraphQL interface (re-exported identically by `artemis-code-first`).
///
/// When a schema path is configured (`#[graphql(schema = "...")]` or
/// `[package.metadata.artemis] schema`), verifies at compile time that the
/// type is an `interface` in the SDL, that each variant's inner type is an
/// object type implementing that interface, and (when `#[graphql(field(...))]`
/// declarations are present) that those fields and arguments match the SDL.
///
/// ```
/// use artemis_schema_first::{Interface, SimpleObject};
/// use artemis_server::{Request, Server};
///
/// #[derive(SimpleObject)]
/// struct Book { id: String, title: String }
///
/// #[derive(SimpleObject)]
/// struct Author { id: String, name: String }
///
/// #[derive(Interface)]
/// enum Node {
///     Book(Book),
///     Author(Author),
/// }
///
/// let server = Server::builder()
///     .sdl("
///         type Query { nodes: [Node!]! }
///         interface Node { id: ID! }
///         type Book implements Node { id: ID! title: String! }
///         type Author implements Node { id: ID! name: String! }
///     ")
///     .query("nodes", |_| Ok(vec![
///         Node::Book(Book { id: "b1".into(), title: "Dune".into() }),
///         Node::Author(Author { id: "a1".into(), name: "Frank Herbert".into() }),
///     ]))
///     .build()
///     .unwrap();
///
/// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// let resp = rt.block_on(server.execute(Request::new(
///     "{ nodes { __typename id ... on Book { title } ... on Author { name } } }"
/// )));
/// assert_eq!(
///     resp.to_json_string(),
///     r#"{"data":{"nodes":[{"__typename":"Book","id":"b1","title":"Dune"},{"__typename":"Author","id":"a1","name":"Frank Herbert"}]}}"#
/// );
/// ```
#[proc_macro_derive(Interface, attributes(graphql))]
pub fn derive_interface(item: TokenStream) -> TokenStream {
    artemis_macros_impl::derive_interface(item.into()).into()
}
