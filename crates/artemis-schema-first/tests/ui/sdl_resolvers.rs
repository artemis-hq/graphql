//! SDL-checked resolver diagnostics (unknown names, arguments, and return types).
//! The schema path is relative to trybuild's generated project
//! (`target/tests/trybuild/artemis-schema-first`).
#![allow(unused)]

use artemis_schema_first::{query, resolvers};
use artemis_server::{Error, Id, Value};

struct UnknownNames;

#[resolvers(schema = "../../../../crates/artemis-schema-first/tests/fixtures/library.graphql")]
impl UnknownNames {
    #[query]
    fn bok(id: String) -> Option<Value> {
        None
    }

    #[resolver(Bok.title)]
    fn title() -> String {
        String::new()
    }

    #[resolver(Book.titel)]
    fn book_title() -> String {
        String::new()
    }

    #[resolver(Node.id)]
    fn node_id() -> String {
        String::new()
    }

    #[mutation("removeBook")]
    fn remove(id: String) -> bool {
        true
    }
}

struct BadArguments;

#[resolvers(schema = "../../../../crates/artemis-schema-first/tests/fixtures/library.graphql")]
impl BadArguments {
    // Missing the required `id` argument.
    #[query]
    fn book() -> Option<Value> {
        None
    }

    // Unknown argument, nullable argument without `Option`, wrong scalar.
    #[query]
    fn books(frist: Option<i32>, genre: String, filter: Option<i64>) -> Vec<Value> {
        Vec::new()
    }

    // `ID` arguments are strings.
    #[query]
    fn rating(id: i64) -> Option<f64> {
        None
    }

    // No arguments at all.
    #[query]
    fn count(verbose: bool) -> i32 {
        0
    }
}

struct BadReturnTypes;

#[resolvers(schema = "../../../../crates/artemis-schema-first/tests/fixtures/library.graphql")]
impl BadReturnTypes {
    #[query]
    fn count() -> Option<i32> {
        None
    }

    #[query]
    fn titles() -> String {
        String::new()
    }

    #[query]
    async fn rating(id: String) -> Result<Vec<f64>, Error> {
        Ok(Vec::new())
    }

    #[resolver(Book.title)]
    fn title() -> i64 {
        0
    }

    #[resolver(Book)]
    fn author() -> String {
        String::new()
    }

    // `Id` is only for `ID`, not `String`.
    #[resolver(Author.name)]
    fn author_name() -> Id {
        Id::from("a")
    }

    // Fine: `Value` and user types are left to rustc and the server.
    #[query]
    fn book(id: String) -> Option<Value> {
        None
    }
}

// Unsupported integer width (`u16` is not in the five accepted `Int` types).
#[query("count", schema = "../../../../crates/artemis-schema-first/tests/fixtures/library.graphql")]
fn count_u16() -> u16 {
    0
}

fn main() {}
