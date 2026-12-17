//! Compile-time SDL checks for user-defined Rust types and custom scalars:
//! mismatched custom scalars, `SimpleObject`, `InputObject`, `Enum`, stream
//! items, and interface implementors fail at compile time with clear messages.
#![allow(unused)]

use artemis_schema_first::{Enum, InputObject, Scalar, SimpleObject, resolvers};
use artemis_server::stream::{Iter, Stream, iter};
use artemis_server::{Id, IntoValue, Value};

#[derive(Scalar, Clone, Copy)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
struct DateTime(i64);

#[derive(Scalar, Clone)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
struct Decimal(String);

#[derive(Enum, Clone, Copy)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
enum Genre {
    ScienceFiction,
    Poetry,
    History,
}

#[derive(Enum, Clone, Copy)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
enum Currency {
    Usd,
    Eur,
}

#[derive(SimpleObject, Clone)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
struct Author {
    id: Id,
    name: String,
}

#[derive(SimpleObject, Clone)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
struct Shelf {
    label: String,
}

/// 1. Mismatched custom scalar (`DateTime` where SDL expects `Decimal!`) and
///    mismatched enum (`Currency` where SDL expects `Genre!`) on `SimpleObject`.
#[derive(SimpleObject, Clone)]
#[graphql(
    name = "Book",
    schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql",
    resolvers = "author"
)]
struct BadBook {
    id: Id,
    title: String,
    price: DateTime,
    published: Option<DateTime>,
    genre: Currency,
    summary: Option<String>,
}

/// 2. Mismatched custom scalar and enum on `InputObject` fields.
#[derive(InputObject)]
#[graphql(
    name = "BookFilter",
    schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql"
)]
struct BadBookFilter {
    title_contains: Option<String>,
    genre: Option<Currency>,
    max_price: Option<DateTime>,
}

#[derive(InputObject)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
struct AuthorFilter {
    name_contains: Option<String>,
}

/// A custom `IntoValue` type without `GraphQLType` (and no `#[graphql(unchecked)]`).
struct MissingGraphQLType;

impl IntoValue for MissingGraphQLType {
    fn into_value(self) -> Value {
        Value::Null
    }
}

struct BadResolvers;

#[resolvers(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
impl BadResolvers {
    /// 3. Wrong `SimpleObject` return type (`BadBook` where SDL expects `Author!`).
    #[resolver(Book.author)]
    fn book_author() -> BadBook {
        unreachable!()
    }

    /// 4. Wrong `InputObject` argument type (`AuthorFilter` where SDL expects `BookFilter`).
    #[query]
    fn search(filter: Option<AuthorFilter>) -> Vec<Value> {
        let _ = filter;
        Vec::new()
    }

    /// 5. Concrete object that does not implement `Node` returned for `Query.node: Node`.
    #[query]
    fn node(id: Id) -> Option<Shelf> {
        let _ = id;
        None
    }

    /// 6. Stream item type mismatch (`Author` where SDL expects `[Book!]!`).
    #[query(stream)]
    fn books_stream() -> impl Stream<Item = Author> + Send + 'static {
        iter(Vec::<Author>::new())
    }

    /// 7. Named stream item type mismatch (`Author` where SDL expects `Book!`).
    #[subscription]
    fn book_added() -> Iter<std::vec::IntoIter<Author>> {
        iter(Vec::<Author>::new())
    }

    /// 8. Custom `IntoValue` type without `GraphQLType` or `#[graphql(unchecked)]`.
    #[query]
    fn author(id: Id) -> Option<MissingGraphQLType> {
        let _ = id;
        None
    }
}

fn main() {}
