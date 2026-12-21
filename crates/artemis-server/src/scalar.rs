//! Custom scalar traits and built-in scalar coercers.

use std::sync::Arc;

use artemis_core::{FieldError, OrderedMap, Value};
use artemis_parser as ast;

pub use artemis_core::ScalarCoercer;

use crate::context::Shared;
use crate::error::Error;

/// Focused single-trait definition for custom GraphQL scalars.
///
/// Implement `CustomScalar` on any struct (including newtypes wrapping
/// third-party types such as `serde_json::Value`, `chrono::DateTime`, or
/// `rust_decimal::Decimal`), then pair it with
/// `#[derive(Scalar)] #[graphql(custom)]` (from `artemis-schema-first` or
/// `artemis-code-first`) to automatically generate `FromValue`, `IntoValue`,
/// `AsFieldValue`, `TakeFieldValue`, `GraphQLType`, `InputType` (unless
/// `output_only`), `OutputType`, and `register_scalar`.
pub trait CustomScalar: Sized + Send + Sync + 'static {
    /// GraphQL scalar name (for example `"DateTime"`, `"Decimal"`, or `"JSON"`).
    const NAME: &'static str;

    /// Borrow-convert `self` into a GraphQL [`Value`].
    fn to_value(&self) -> Value;

    /// Move-convert `self` into a GraphQL [`Value`].
    ///
    /// Defaults to calling [`CustomScalar::to_value`]; override when moving
    /// owned data avoids cloning.
    #[inline]
    fn into_value_owned(self) -> Value {
        self.to_value()
    }

    /// Convert a coerced GraphQL [`Value`] into `Self`.
    fn from_scalar_value(value: &Value) -> Result<Self, Error>;

    /// Return the [`ScalarCoercer`] used to validate and coerce literals,
    /// input variables, and serialized outputs for this scalar.
    fn coercer() -> impl ScalarCoercer + 'static;
}

/// Built-in [`ScalarCoercer`] for arbitrary JSON custom scalars.
///
/// Pair with `#[derive(Scalar)] #[graphql(name = "JSON", coercer = JsonCoercer)]`
/// on either `struct Json(pub Value)` (no extra crate features required) or
/// `struct Json(pub serde_json::Value)` (with the `serde-json` feature enabled).
///
/// Accepts any JSON-representable GraphQL value (`null`, booleans, integers,
/// finite floats, strings, lists, objects, and typed objects materialized via
/// [`TypedObject::to_value_object`](artemis_core::TypedObject::to_value_object))
/// in variable inputs, serialized outputs, and inline GraphQL literals,
/// rejecting [`Value::Enum`], non-finite floats, and unresolved variables.
#[derive(Debug, Default, Clone, Copy)]
pub struct JsonCoercer;

fn coerce_json_value(value: &Value) -> Result<Value, FieldError> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Boolean(b) => Ok(Value::Boolean(*b)),
        Value::Int(i) => Ok(Value::Int(*i)),
        Value::Float(f) => {
            if f.is_finite() {
                Ok(Value::Float(*f))
            } else {
                Err(FieldError::new("JSON cannot represent non-finite float"))
            }
        }
        Value::String(s) => Ok(Value::String(s.clone())),
        Value::Enum(e) => Err(FieldError::new(format!(
            "JSON cannot represent enum value `{e}`"
        ))),
        Value::List(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(coerce_json_value(item)?);
            }
            Ok(Value::List(out))
        }
        Value::Object(map) => {
            let mut out = OrderedMap::with_capacity(map.len());
            for (k, v) in map {
                out.insert(k.clone(), coerce_json_value(v)?);
            }
            Ok(Value::Object(out))
        }
        Value::Typed(obj) => {
            let map = obj.to_value_object();
            let mut out = OrderedMap::with_capacity(map.len());
            for (k, v) in map {
                out.insert(k, coerce_json_value(&v)?);
            }
            Ok(Value::Object(out))
        }
    }
}

fn coerce_json_literal(literal: &ast::Value) -> Result<Value, FieldError> {
    match &literal.kind {
        ast::ValueKind::Null => Ok(Value::Null),
        ast::ValueKind::Boolean(b) => Ok(Value::Boolean(*b)),
        ast::ValueKind::Int(s) => {
            if let Ok(i) = s.parse::<i64>() {
                Ok(Value::Int(i))
            } else if let Ok(f) = s.parse::<f64>()
                && f.is_finite()
            {
                Ok(Value::Float(f))
            } else {
                Err(FieldError::new(format!(
                    "JSON integer literal out of range: {s}"
                )))
            }
        }
        ast::ValueKind::Float(s) => s
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .map(Value::Float)
            .ok_or_else(|| {
                FieldError::new(format!(
                    "JSON cannot represent non-finite float literal: {s}"
                ))
            }),
        ast::ValueKind::String(s) => Ok(Value::String(s.value.as_str().to_owned())),
        ast::ValueKind::Enum(name) => Err(FieldError::new(format!(
            "JSON cannot represent enum literal `{}`",
            name.as_str()
        ))),
        ast::ValueKind::Variable(name) => Err(FieldError::new(format!(
            "JSON literal cannot contain variable `${}`",
            name.as_str()
        ))),
        ast::ValueKind::List(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(coerce_json_literal(item)?);
            }
            Ok(Value::List(out))
        }
        ast::ValueKind::Object(fields) => {
            let mut out = OrderedMap::with_capacity(fields.len());
            for field in fields {
                out.insert(
                    field.name.as_str().to_owned(),
                    coerce_json_literal(&field.value)?,
                );
            }
            Ok(Value::Object(out))
        }
    }
}

impl ScalarCoercer for JsonCoercer {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        coerce_json_value(value)
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        coerce_json_value(value)
    }

    fn parse_literal(&self, literal: &ast::Value) -> Result<Value, FieldError> {
        coerce_json_literal(literal)
    }
}

/// A [`ScalarCoercer`] from two closures (see
/// [`crate::ServerBuilder::scalar`]): `serialize` turns a resolver's
/// value into the wire representation, `parse` validates and converts
/// client input (variables and, through them, literals).
pub(crate) struct FnScalar<S, P> {
    pub(crate) serialize: S,
    pub(crate) parse: P,
    pub(crate) shared: Arc<Shared>,
}

impl<S, P> ScalarCoercer for FnScalar<S, P>
where
    S: Fn(&Value) -> Result<Value, Error> + Send + Sync,
    P: Fn(&Value) -> Result<Value, Error> + Send + Sync,
{
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        (self.serialize)(value).map_err(|e| self.shared.policy.map(e))
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        (self.parse)(value).map_err(|e| self.shared.policy.map(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_coercer_accepts_json_values_and_rejects_enum_and_non_finite_float() {
        let coercer = JsonCoercer;
        let sample = Value::object([
            ("null", Value::Null),
            ("b", Value::Boolean(true)),
            ("i", Value::Int(42)),
            ("f", Value::Float(1.5)),
            ("s", Value::String("ok".to_owned())),
            ("arr", Value::List(vec![Value::Int(1), Value::Null])),
        ]);
        assert_eq!(coercer.parse_value(&sample).unwrap(), sample);
        assert_eq!(coercer.serialize(&sample).unwrap(), sample);

        assert!(coercer.parse_value(&Value::Enum("FOO".into())).is_err());
        assert!(coercer.serialize(&Value::Enum("FOO".into())).is_err());
        assert!(coercer.parse_value(&Value::Float(f64::NAN)).is_err());
        assert!(coercer.serialize(&Value::Float(f64::INFINITY)).is_err());
    }

    #[test]
    fn json_coercer_parses_inline_literals_and_rejects_enums() {
        let parsed_doc = artemis_parser::parse(
            r#"{ f(a: { n: 1, f: 2.5, s: "hi", ok: true, z: null, list: [1, "x"] }, bad: MY_ENUM) }"#,
        );
        assert!(parsed_doc.errors.is_empty(), "{:?}", parsed_doc.errors);
        let doc = parsed_doc.document;
        let ast::Definition::Operation(op) = &doc.definitions[0] else {
            panic!("expected operation");
        };
        let ast::Selection::Field(field) = &op.selection_set.selections[0] else {
            panic!("expected field");
        };

        let coercer = JsonCoercer;
        let parsed = coercer.parse_literal(&field.arguments[0].value).unwrap();
        assert_eq!(
            parsed.to_json_string(),
            r#"{"n":1,"f":2.5,"s":"hi","ok":true,"z":null,"list":[1,"x"]}"#
        );

        let err = coercer
            .parse_literal(&field.arguments[1].value)
            .unwrap_err();
        assert!(err.message.contains("enum"), "unexpected error: {err:?}");
    }
}
