//! Compile-fail UI test verifying `#[derive(Scalar)] #[graphql(output_only)]`
//! is rejected in GraphQL input positions (`InputObject` fields and resolver arguments).
#![allow(unused)]

use artemis_schema_first::{InputObject, Scalar, resolvers};

#[derive(Scalar)]
#[graphql(output_only)]
struct RichText(String);

#[derive(InputObject)]
struct BadInput {
    body: RichText,
}

struct Api;

#[resolvers]
impl Api {
    #[query]
    fn render(body: RichText) -> RichText {
        body
    }
}

fn main() {}
