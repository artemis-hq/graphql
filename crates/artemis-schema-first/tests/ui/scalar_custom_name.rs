//! Compile-fail UI test for the `const` checks `#[derive(Scalar)]
//! #[graphql(custom)]` emits on `CustomScalar::NAME`: a built-in scalar name is
//! rejected, and an explicit `#[graphql(name = "...")]` must match `NAME`.
#![allow(unused)]

use artemis_schema_first::Scalar;
use artemis_server::{CustomScalar, Error, ScalarCoercer, Value};

struct Passthrough;

impl ScalarCoercer for Passthrough {
    fn serialize(&self, v: &Value) -> Result<Value, artemis_server::FieldError> {
        Ok(v.clone())
    }
    fn parse_value(&self, v: &Value) -> Result<Value, artemis_server::FieldError> {
        Ok(v.clone())
    }
}

macro_rules! custom_scalar {
    ($ty:ident, $name:literal) => {
        impl CustomScalar for $ty {
            const NAME: &'static str = $name;
            fn to_value(&self) -> Value {
                Value::Null
            }
            fn from_scalar_value(_: &Value) -> Result<Self, Error> {
                Ok(Self)
            }
            fn coercer() -> impl ScalarCoercer + 'static {
                Passthrough
            }
        }
    };
}

#[derive(Scalar)]
#[graphql(custom)]
struct BuiltinName;
custom_scalar!(BuiltinName, "String");

#[derive(Scalar)]
#[graphql(custom, name = "Stamp")]
struct MismatchedName;
custom_scalar!(MismatchedName, "Timestamp");

fn main() {}
