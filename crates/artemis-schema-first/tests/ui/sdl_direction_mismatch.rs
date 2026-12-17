//! Compile-time SDL direction checks: output-only custom scalars and
//! `SimpleObject`s are rejected in input positions, and `InputObject`s are
//! rejected in output positions.
#![allow(unused)]

use std::borrow::Cow;

use artemis_schema_first::{InputObject, SimpleObject, resolvers};
use artemis_server::schema::{GraphQLType, OutputType, TypeRegistry};
use artemis_server::{Error, FromValue, Id, IntoValue, Value};

/// Output-only custom scalar (implements `GraphQLType` + `OutputType`, NOT
/// `InputType`). Even if it implements `FromValue`, using it in an input
/// position fails compile-time SDL direction checking.
#[derive(Clone)]
struct RichText(String);

impl IntoValue for RichText {
    fn into_value(self) -> Value {
        Value::String(self.0)
    }
}

impl FromValue for RichText {
    fn from_value(value: &Value) -> Result<Self, Error> {
        String::from_value(value).map(Self)
    }
}

impl GraphQLType for RichText {
    const SDL_TYPE_NAME: Option<&'static str> = Some("RichText");

    fn type_name() -> Cow<'static, str> {
        Cow::Borrowed("RichText")
    }

    fn register(_registry: &mut TypeRegistry) {}
}

impl OutputType for RichText {}

#[derive(SimpleObject, Clone)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
struct Author {
    id: Id,
    name: String,
}

#[derive(InputObject)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
struct BookFilter {
    title_contains: Option<String>,
}

/// 1. Output-only custom scalar in an `InputObject` field.
#[derive(InputObject)]
#[graphql(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
struct RichTextInput {
    body: RichText,
}

struct DirectionErrors;

#[resolvers(schema = "../../../../crates/artemis-schema-first/tests/fixtures/typed_sdl.graphql")]
impl DirectionErrors {
    /// 2. Output-only custom scalar used as a resolver argument.
    #[query]
    fn render(body: RichText) -> RichText {
        body
    }

    /// 3. `InputObject` returned in an output position.
    #[query]
    fn book(id: Id) -> Option<BookFilter> {
        let _ = id;
        None
    }

    /// 4. `SimpleObject` used in an input argument position.
    #[query]
    fn search(filter: Option<Author>) -> Vec<Value> {
        let _ = filter;
        Vec::new()
    }
}

fn main() {}
