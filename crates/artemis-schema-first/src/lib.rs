//! Schema-first proc macros for [`artemis-server`]: resolver and entity
//! registration with typed argument, parent and context extraction, unified
//! derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`,
//! `Interface`, and `Representation`), and optional compile-time checks
//! against the SDL.
//!
//! Every expansion emits plain calls into `artemis-server`'s public API
//! (`ServerBuilder::query`, `resolver`, `entity_loader`, `Ctx::arg`,
//! `input_field`, …), and the server's startup verification checks everything
//! registered. See the crate's `README.md` for the full attribute and
//! parameter reference tables.
//!
//! # Overview
//!
//! - **Resolvers**: Put [`#[resolvers]`](macro@resolvers) on an inherent `impl`
//!   block (implementing [`Registration`]) or annotate free functions with
//!   [`#[query]`](macro@query), [`#[mutation]`](macro@mutation),
//!   [`#[subscription]`](macro@subscription), [`#[resolver]`](macro@resolver),
//!   [`#[entity]`](macro@entity), or [`#[entity_key]`](macro@entity_key).
//!   Add `stream` on `#[query]`, `#[mutation]`, or `#[resolver]` for
//!   incremental `@stream` list fields.
//! - **Parameters**: Plain parameters decode GraphQL arguments (or
//!   representation fields in `#[entity]` / `#[entity_key]`). Annotate with
//!   `#[data]`, `#[extract]` (`FromRequestCtx` / `FromCtx` / `FromEntityCtx`),
//!   `#[local]`, `#[loader]`, `#[parent]` / `#[parent("field")]`, or `#[rep]`;
//!   or take `ContextData`, `LocalContext`, `DataLoader<L>`, or `&Ctx<'_>`.
//! - **Derives**: [`SimpleObject`], [`InputObject`], [`Enum`], [`Scalar`],
//!   [`Union`], and [`Interface`] are the single unified derives shared with
//!   `artemis-code-first` (emitting both value conversions and schema
//!   metadata), alongside [`Representation`] for federation `_entities`.
//! - **Compile-time SDL checks**: Pass `schema = "path/to/schema.graphql"`
//!   (or a list of files/directories) on any macro, or configure
//!   `[package.metadata.artemis] schema = ...` in `Cargo.toml`, to validate
//!   types, fields, arguments, nullability, streams, and derives at compile
//!   time. Pass `crate = ::my_server` if `artemis-server` is renamed.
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

use proc_macro::TokenStream;

/// Register the marked functions of an inherent `impl` block and implement
/// `artemis_server::Registration` for its type.
///
/// Arguments (all optional): a default type for `#[resolver]` / `#[entity]` /
/// `#[entity_key]` methods, `schema = "path"` for compile-time SDL checks, and
/// `crate = path` for a renamed `artemis-server`.
///
/// ```no_run
/// use artemis_schema_first::resolvers;
/// use artemis_server::Server;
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
/// let _server = Server::builder()
///     .sdl("type Query { hello(name: String): String! }")
///     .register(Greeter { greeting: "Hi".into() })
///     .build()
///     .unwrap();
/// ```
#[proc_macro_attribute]
pub fn resolvers(attr: TokenStream, item: TokenStream) -> TokenStream {
    artemis_macros_impl::resolvers(attr.into(), item.into()).into()
}

/// Register a function as a field resolver of the query root type; on a free
/// function this also defines `register_<name>`. With `stream`
/// (`#[query(stream)]`, `#[query("name", stream)]`), the function returns a
/// stream of a list field's items.
///
/// ```no_run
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
/// let _server = Server::builder()
///     .sdl("type Query { add(a: Int!, b: Int!): Int! double(n: Int!): Int! }")
///     .register((register_add, register_twice))
///     .build()
///     .unwrap();
/// ```
#[proc_macro_attribute]
pub fn query(attr: TokenStream, item: TokenStream) -> TokenStream {
    artemis_macros_impl::query(attr.into(), item.into()).into()
}

/// Register a function as a field resolver of the mutation root type; on a
/// free function this also defines `register_<name>`. Supports `stream` for
/// list-stream mutation fields.
///
/// ```no_run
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
/// let _server = Server::builder()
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

/// Register a function as the subscribe resolver of a subscription root field,
/// returning the source `Stream + Send + 'static` (or `Result<S, E>`). On a
/// free function this also defines `register_<name>`.
///
/// ```no_run
/// use artemis_schema_first::{query, subscription};
/// use artemis_server::stream::{Stream, iter};
/// use artemis_server::Server;
///
/// #[query]
/// fn ok() -> bool { true }
///
/// #[subscription("countdown")]
/// async fn count_down(from: i32) -> impl Stream<Item = i32> + Send + 'static {
///     iter((0..=from).rev())
/// }
///
/// let _server = Server::builder()
///     .sdl("type Query { ok: Boolean! } type Subscription { countdown(from: Int!): Int! }")
///     .register((register_ok, register_count_down))
///     .build()
///     .unwrap();
/// ```
#[proc_macro_attribute]
pub fn subscription(attr: TokenStream, item: TokenStream) -> TokenStream {
    artemis_macros_impl::subscription(attr.into(), item.into()).into()
}

/// Register a function as the resolver of `Type.field`:
/// `#[resolver(Type.field)]`, `#[resolver(Type)]`, or `#[resolver("field")]`
/// inside `#[resolvers(Type)]`. On a free function this also defines
/// `register_<name>`. Add `stream` for a list-stream field resolver.
///
/// ```no_run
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
/// let _server = Server::builder()
///     .sdl("type Query { me: User! } type User { firstName: String! lastName: String! fullName: String! }")
///     .register((register_me, register_full_name))
///     .build()
///     .unwrap();
/// ```
#[proc_macro_attribute]
pub fn resolver(attr: TokenStream, item: TokenStream) -> TokenStream {
    artemis_macros_impl::resolver(attr.into(), item.into()).into()
}

/// Register a federation reference resolver for an entity type.
///
/// - On a function: `#[entity(Type)]` (per-representation) or
///   `#[entity(Type, batch)]` (batched). Defines `register_<name>` on free
///   functions.
/// - On a `#[resolvers]` impl block or unit struct:
///   `#[entity(Type, key = "sku", loader = L)]` (or `key = ["a", "b"]`, with
///   optional `loader_name = "..."`) or `#[entity(Type, from_representation)]`.
///
/// For custom key projection, use [`#[entity_key]`](macro@entity_key).
///
/// ```no_run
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
/// let _server = Server::builder()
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

/// Register a synchronous key-projection function for a dataloader-backed
/// federation entity: `#[entity_key(Type, loader = L)]` (with optional
/// `loader_name = "..."`). Returns `K` or `Option<K>` (rejecting `None` with
/// `BAD_USER_INPUT`). On a free function this also defines `register_<name>`.
///
/// ```no_run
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
/// let _server = Server::builder()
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
/// object (re-exported identically by `artemis-code-first`).
///
/// Supports `#[graphql(skip)]`, `#[graphql(unchecked)]`,
/// `#[graphql(resolvers = ...)]`, `#[graphql(complex)]`, `schema = "..."`,
/// and federation directives (`key`, `shareable`, `tag`, `inaccessible`).
///
/// ```no_run
/// use artemis_schema_first::SimpleObject;
/// use artemis_server::Server;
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
/// let _server = Server::builder()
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
/// Ignores `"__typename"` and unknown fields by default (opt in to strictness
/// with `#[graphql(deny_unknown_fields)]`). Supports `name`, `rename_all`,
/// `crate`, field `name`, `default`, `default = expr`, `typename`, and `skip`.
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
/// Supports `name`, `coercer = T`, `serialize = f, parse = g`, `output_only`,
/// `custom` (`CustomScalar`), and inline `to_value = f, from_value = g`.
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
/// ```
///
/// An `#[graphql(output_only)]` scalar fails to compile in an input position:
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
/// ```no_run
/// use artemis_schema_first::{SimpleObject, Union};
/// use artemis_server::Server;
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
/// let _server = Server::builder()
///     .sdl("type Query { search: [SearchResult!]! } union SearchResult = Book | Author type Book { title: String! } type Author { name: String! }")
///     .query("search", |_| Ok(vec![
///         SearchResult::Book(Book { title: "Dune".into() }),
///         SearchResult::Author(Author { name: "Frank Herbert".into() }),
///     ]))
///     .build()
///     .unwrap();
/// ```
#[proc_macro_derive(Union, attributes(graphql))]
pub fn derive_union(item: TokenStream) -> TokenStream {
    artemis_macros_impl::derive_union(item.into()).into()
}

/// Derive `IntoValue` (for `Self` and `Box<Self>`), `GraphQLType`, and
/// `OutputType` for an enum of single-field tuple variants representing a
/// GraphQL interface (re-exported identically by `artemis-code-first`).
///
/// ```no_run
/// use artemis_schema_first::{Interface, SimpleObject};
/// use artemis_server::Server;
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
/// let _server = Server::builder()
///     .sdl("type Query { nodes: [Node!]! } interface Node { id: ID! } type Book implements Node { id: ID! title: String! } type Author implements Node { id: ID! name: String! }")
///     .query("nodes", |_| Ok(vec![
///         Node::Book(Book { id: "b1".into(), title: "Dune".into() }),
///         Node::Author(Author { id: "a1".into(), name: "Frank Herbert".into() }),
///     ]))
///     .build()
///     .unwrap();
/// ```
#[proc_macro_derive(Interface, attributes(graphql))]
pub fn derive_interface(item: TokenStream) -> TokenStream {
    artemis_macros_impl::derive_interface(item.into()).into()
}
