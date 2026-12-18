//! Compile-fail diagnostics for the six unified derives imported through
//! `artemis-code-first` (`SimpleObject`, `InputObject`, `Enum`, `Scalar`,
//! `Union`, `Interface`).
#![allow(unused)]

use artemis_code_first::{Enum, InputObject, Interface, Scalar, SimpleObject, Union};
use artemis_server::{Error, Value};

fn ser(v: &Value) -> Result<Value, Error> {
    Ok(v.clone())
}

// Removed synonym attributes point to the single unified spelling.
#[derive(SimpleObject)]
#[graphql(rename_fields = "snake_case")]
struct OldSimpleObject {
    #[graphql(internal)]
    hidden: String,
    #[graphql(skip, name = "x")]
    skipped_named: String,
    #[graphql(skip, shareable)]
    skipped_dir: String,
}

#[derive(InputObject)]
#[graphql(server_crate = ::artemis_server)]
struct OldInputObject {
    #[graphql(skip, default = 1)]
    skipped_default: i64,
    #[graphql(skip, default_sdl = "1")]
    skipped_default_sdl: i64,
}

#[derive(Enum)]
#[graphql(rename_items = "camelCase")]
enum OldEnum {
    Alpha,
}

// Malformed federation directives on unified SimpleObject.
#[derive(SimpleObject)]
#[graphql(key(resolvable = false))]
struct BadKeyDirective {
    id: String,
    #[graphql(override_from(label = "percent(10)"))]
    name: String,
}

// Scalar diagnostics.
#[derive(Scalar)]
#[graphql(serialize = ser)]
struct MissingParse(String);

#[derive(Scalar)]
struct UnitScalar;

// Code-first-only Union and Interface diagnostics.
#[derive(Union)]
enum BadUnion {
    Unit,
}

#[derive(Interface)]
enum BadInterface {
    Named { id: String },
}

fn main() {}
