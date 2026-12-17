//! Compile-time SDL checks for unified `#[derive(Union)]` and
//! `#[derive(Interface)]`: wrong SDL kind, non-member union variant,
//! non-implementing interface variant, and mismatched `field(...)` metadata.
#![allow(unused)]

use artemis_schema_first::{Enum, Interface, Scalar, SimpleObject, Union};
use artemis_server::Id;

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

#[derive(SimpleObject, Clone)]
#[graphql(
    schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql",
    resolvers = "author"
)]
struct Book {
    id: Id,
    title: String,
    price: Decimal,
    published: Option<i64>,
    genre: Genre,
    summary: Option<String>,
}

#[derive(SimpleObject, Clone)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
struct Shelf {
    label: String,
}

/// 1. `Union` targeting a non-union SDL type (`Book` is an object type).
#[derive(Union)]
#[graphql(
    name = "Book",
    schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql"
)]
enum WrongUnionKind {
    Book(Book),
}

/// 2. `Union` with a variant whose inner type (`Shelf`) is not a member of `SearchResult`.
#[derive(Union)]
#[graphql(
    name = "SearchResult",
    schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql"
)]
enum NonMemberUnion {
    Book(Book),
    Shelf(Shelf),
}

/// 3. `Interface` targeting a non-interface SDL type (`SearchResult` is a union).
#[derive(Interface)]
#[graphql(
    name = "SearchResult",
    schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql"
)]
enum WrongInterfaceKind {
    Book(Book),
}

/// 4. `Interface` with a variant (`Shelf`) that does not implement `Node` in the SDL.
#[derive(Interface)]
#[graphql(
    name = "Node",
    schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql"
)]
enum NonImplementingInterface {
    Book(Book),
    Shelf(Shelf),
}

/// 5. `Interface` with `#[graphql(field(...))]` declarations that disagree with the SDL.
#[derive(Interface)]
#[graphql(
    name = "Node",
    schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql",
    field(name = "ghost", ty = "String"),
    field(name = "id", ty = "bool"),
    field(
        name = "label",
        ty = "String",
        arg(name = "unknown_arg", ty = "bool")
    )
)]
enum BadInterfaceFields {
    Book(Book),
}

/// 5b. `Interface` with `#[graphql(field(...))]` whose custom scalar disagrees with SDL (`Decimal` vs `String`).
#[derive(Interface)]
#[graphql(
    name = "Node",
    schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql",
    field(name = "label", ty = "Decimal")
)]
enum BadInterfaceFieldScalar {
    Book(Book),
}

/// 6. Wrong item kind (`struct` instead of `enum`).
#[derive(Union)]
struct UnionOnStruct {
    x: i32,
}

#[derive(Interface)]
struct InterfaceOnStruct {
    x: i32,
}

fn main() {}
