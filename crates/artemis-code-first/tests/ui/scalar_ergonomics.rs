//! Compile-fail UI test for ergonomic `#[derive(Scalar)]` diagnostics
//! (`output_only` in code-first input positions, `coercer` mutual exclusion
//! with `serialize`/`parse`, `custom` conflicts, and `output_only` + `from_value`).
#![allow(unused)]

use artemis_code_first::{InputObject, Scalar, object};
use artemis_server::{Error, FieldError, ScalarCoercer, Value};

struct DummyCoercer;

impl ScalarCoercer for DummyCoercer {
    fn serialize(&self, v: &Value) -> Result<Value, FieldError> {
        Ok(v.clone())
    }
    fn parse_value(&self, v: &Value) -> Result<Value, FieldError> {
        Ok(v.clone())
    }
}

fn ser(v: &Value) -> Result<Value, Error> {
    Ok(v.clone())
}

fn to_v(s: &ConflictOutputOnly) -> Value {
    Value::String(s.0.clone())
}

fn from_v(v: &Value) -> Result<ConflictOutputOnly, Error> {
    Ok(ConflictOutputOnly(v.as_str().unwrap_or_default().to_owned()))
}

#[derive(Scalar)]
#[graphql(output_only)]
struct RichText(String);

#[derive(InputObject)]
struct BadCodeFirstInput {
    body: RichText,
}

struct BadQuery;

#[object(name = "Query")]
impl BadQuery {
    fn echo(body: RichText) -> RichText {
        body
    }
}

#[derive(Scalar)]
#[graphql(coercer = DummyCoercer, serialize = ser, parse = ser)]
struct ConflictCoercer(String);

#[derive(Scalar)]
#[graphql(custom, coercer = DummyCoercer)]
struct ConflictCustom(String);

#[derive(Scalar)]
#[graphql(output_only, to_value = to_v, from_value = from_v)]
struct ConflictOutputOnly(String);

fn main() {}
