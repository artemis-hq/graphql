//! `#[extract]` on a type with no extractor impl names the missing public
//! trait, not the macros' private dispatch helpers.
#![allow(unused)]

use artemis_schema_first::resolvers;
use artemis_server::Value;

struct NoImpl;

struct R;

#[resolvers]
impl R {
    #[query]
    fn required(#[extract] m: NoImpl) -> i32 {
        0
    }

    #[query]
    async fn optional(#[extract] m: Option<NoImpl>) -> i32 {
        0
    }

    #[entity(Item)]
    fn item(id: String, #[extract] m: NoImpl) -> Value {
        Value::Null
    }
}

fn main() {}
