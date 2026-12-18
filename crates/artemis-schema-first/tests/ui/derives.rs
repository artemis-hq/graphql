//! Derive diagnostics for `InputObject`, `Enum`, and `SimpleObject` (including
//! SDL checks). Schema paths are relative to trybuild's generated project
//! (`target/tests/trybuild/artemis-schema-first`).
#![allow(unused)]

use artemis_schema_first::{Enum, InputObject, SimpleObject};

#[derive(InputObject)]
enum InputNotAStruct {
    A,
}

#[derive(InputObject)]
struct InputTuple(i32);

#[derive(Enum)]
enum WithData {
    A(i32),
}

#[derive(Enum)]
#[graphql(rename_all = "kebab-case")]
enum BadRule {
    A,
}

#[derive(InputObject)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/library.graphql")]
struct BookInput {
    title: String,
    genre: Genre,
    published: i64,
    isbn: String,
}

#[derive(Enum)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/library.graphql")]
enum Genre {
    ScienceFiction,
    Poetry,
    Romance,
}

#[derive(InputObject)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/library.graphql", name = "Genre")]
struct InputWrongKind {
    a: i32,
}

// SimpleObject non-struct / tuple / generic / duplicate field names.
#[derive(SimpleObject)]
enum SimpleNotAStruct {
    A,
}

#[derive(SimpleObject)]
struct SimpleTuple(i32);

#[derive(SimpleObject)]
struct Generic<T> {
    x: T,
}

#[derive(SimpleObject)]
struct DuplicateFields {
    #[graphql(name = "same")]
    first: String,
    #[graphql(name = "same")]
    second: String,
}

// SDL checks against `tests/fixtures/simple_object.graphql`.
#[derive(SimpleObject)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/simple_object.graphql")]
struct Prodct {
    sku: String,
}

#[derive(SimpleObject)]
#[graphql(
    schema = "../../../../crates/artemis-schema-first/tests/fixtures/simple_object.graphql",
    name = "ProductInput"
)]
struct SimpleWrongKind {
    name: String,
}

#[derive(SimpleObject)]
#[graphql(
    schema = "../../../../crates/artemis-schema-first/tests/fixtures/simple_object.graphql",
    name = "Product",
    resolvers = ["name", "ghost"]
)]
struct BadProduct {
    sku: String,
    // Listed in `resolvers` AND visible on struct -> conflict.
    name: Option<String>,
    // Wrong scalar type (`Int!` vs `String`).
    stock: String,
    // Wrong list-ness (`[String!]!` vs `String`).
    tags: String,
    // Unknown field (suggests `note`).
    notee: Option<String>,
    // Matches an SDL field that takes arguments (`reviews(first: Int = 5)`).
    reviews: Vec<String>,
    // `warehouse` is missing (neither a field nor listed in `resolvers`).
}

fn main() {}
