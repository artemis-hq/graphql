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
        Value::SharedStr(s) => Ok(Value::SharedStr(Arc::clone(s))),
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
            let mut value = Value::Object(obj.to_value_object());
            coerce_json_value_in_place(&mut value)?;
            Ok(value)
        }
    }
}

fn coerce_json_value_in_place(value: &mut Value) -> Result<(), FieldError> {
    match value {
        Value::Null
        | Value::Boolean(_)
        | Value::Int(_)
        | Value::String(_)
        | Value::SharedStr(_) => Ok(()),
        Value::Float(f) => {
            if f.is_finite() {
                Ok(())
            } else {
                Err(FieldError::new("JSON cannot represent non-finite float"))
            }
        }
        Value::Enum(e) => Err(FieldError::new(format!(
            "JSON cannot represent enum value `{e}`"
        ))),
        Value::List(items) => {
            for item in items {
                coerce_json_value_in_place(item)?;
            }
            Ok(())
        }
        Value::Object(map) => {
            for (_, v) in map.iter_mut() {
                coerce_json_value_in_place(v)?;
            }
            Ok(())
        }
        Value::Typed(obj) => {
            let mut materialized = Value::Object(obj.to_value_object());
            coerce_json_value_in_place(&mut materialized)?;
            *value = materialized;
            Ok(())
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

    fn literal_args(src: &str) -> Vec<ast::Value> {
        let parsed_doc = artemis_parser::parse(src);
        assert!(parsed_doc.errors.is_empty(), "{:?}", parsed_doc.errors);
        let ast::Definition::Operation(op) = &parsed_doc.document.definitions[0] else {
            panic!("expected operation");
        };
        let ast::Selection::Field(field) = &op.selection_set.selections[0] else {
            panic!("expected field");
        };
        field.arguments.iter().map(|a| a.value.clone()).collect()
    }

    #[test]
    fn json_coercer_literal_edge_cases() {
        let coercer = JsonCoercer;
        let args = literal_args(
            "query($x: JSON) { f(a: 9223372036854775807, b: 9223372036854775808, \
             c: -0.0, d: 1e999, e: $x, g: [{ k: [$x] }], h: [[1], []], i: {}) }",
        );
        assert_eq!(
            coercer.parse_literal(&args[0]).unwrap(),
            Value::Int(i64::MAX)
        );
        // Integers beyond `i64` fall back to a finite float.
        assert!(matches!(
            coercer.parse_literal(&args[1]).unwrap(),
            Value::Float(f) if f.is_finite() && f > 9.2e18
        ));
        assert!(matches!(
            coercer.parse_literal(&args[2]).unwrap(),
            Value::Float(f) if f == 0.0 && f.is_sign_negative()
        ));
        let err = coercer.parse_literal(&args[3]).unwrap_err();
        assert!(err.message.contains("non-finite"), "{err:?}");
        let err = coercer.parse_literal(&args[4]).unwrap_err();
        assert!(err.message.contains("variable `$x`"), "{err:?}");
        let err = coercer.parse_literal(&args[5]).unwrap_err();
        assert!(err.message.contains("variable `$x`"), "{err:?}");
        assert_eq!(
            coercer.parse_literal(&args[6]).unwrap(),
            Value::List(vec![Value::List(vec![Value::Int(1)]), Value::List(vec![])])
        );
        assert_eq!(
            coercer.parse_literal(&args[7]).unwrap(),
            Value::Object(OrderedMap::new())
        );
    }

    #[test]
    fn json_coercer_rejects_nested_enums_and_materializes_typed_objects() {
        use std::any::Any;

        use artemis_core::{ObjectField, TypedObject};

        struct Typed;

        impl TypedObject for Typed {
            fn type_name(&self) -> &'static str {
                "Typed"
            }
            fn field(&self, name: &str) -> Option<ObjectField<'_>> {
                (name == "n").then_some(ObjectField::Int(3))
            }
            fn to_value_object(&self) -> OrderedMap<String, Value> {
                OrderedMap::from_iter([("n".to_owned(), Value::Int(3))])
            }
            fn as_any(&self) -> &(dyn Any + Send + Sync) {
                self
            }
            fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
                self
            }
        }

        struct OuterTyped(Value);

        impl TypedObject for OuterTyped {
            fn type_name(&self) -> &'static str {
                "OuterTyped"
            }
            fn field(&self, _name: &str) -> Option<ObjectField<'_>> {
                None
            }
            fn to_value_object(&self) -> OrderedMap<String, Value> {
                OrderedMap::from_iter([
                    ("inner".to_owned(), self.0.clone()),
                    ("label".to_owned(), Value::from("ok")),
                ])
            }
            fn as_any(&self) -> &(dyn Any + Send + Sync) {
                self
            }
            fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
                self
            }
        }

        let coercer = JsonCoercer;
        let typed = Value::List(vec![Value::Typed(Arc::new(Typed))]);
        assert_eq!(
            coercer.serialize(&typed).unwrap(),
            Value::List(vec![Value::object([("n", Value::Int(3))])])
        );

        let nested_enum = Value::object([("a", Value::List(vec![Value::Enum("X".into())]))]);
        let err = coercer.serialize(&nested_enum).unwrap_err();
        assert!(err.message.contains("enum value `X`"), "{err:?}");
        let nested_nan = Value::List(vec![Value::Float(f64::NEG_INFINITY)]);
        assert!(coercer.parse_value(&nested_nan).is_err());
        assert_eq!(
            coercer.parse_value(&Value::Float(-0.0)).unwrap(),
            Value::Float(-0.0)
        );

        // Nested TypedObject containing another TypedObject, valid primitives,
        // and rejection of enum / non-finite float inside TypedObject::to_value_object.
        let nested_typed = Value::Typed(Arc::new(OuterTyped(Value::Typed(Arc::new(Typed)))));
        assert_eq!(
            coercer.serialize(&nested_typed).unwrap(),
            Value::object([
                ("inner", Value::object([("n", Value::Int(3))])),
                ("label", Value::from("ok")),
            ])
        );
        let bad_enum_typed = Value::Typed(Arc::new(OuterTyped(Value::Enum("BAD".into()))));
        assert!(
            coercer
                .serialize(&bad_enum_typed)
                .unwrap_err()
                .message
                .contains("enum value `BAD`")
        );
        let bad_float_typed = Value::Typed(Arc::new(OuterTyped(Value::Float(f64::NAN))));
        assert!(coercer.serialize(&bad_float_typed).is_err());

        // SharedStr is preserved without reallocation in both parse_value / serialize
        // and inside TypedObject::to_value_object (`coerce_json_value_in_place`).
        let shared_arc: Arc<str> = Arc::from("shared-json");
        let parsed = coercer
            .parse_value(&Value::SharedStr(Arc::clone(&shared_arc)))
            .unwrap();
        assert!(matches!(&parsed, Value::SharedStr(a) if Arc::ptr_eq(a, &shared_arc)));
        let serialized = coercer
            .serialize(&Value::SharedStr(Arc::clone(&shared_arc)))
            .unwrap();
        assert!(matches!(&serialized, Value::SharedStr(a) if Arc::ptr_eq(a, &shared_arc)));
        let typed_shared = Value::Typed(Arc::new(OuterTyped(Value::SharedStr(Arc::clone(
            &shared_arc,
        )))));
        let typed_out = coercer.serialize(&typed_shared).unwrap();
        assert!(matches!(
            typed_out.as_object().and_then(|m| m.get("inner")),
            Some(Value::SharedStr(a)) if Arc::ptr_eq(a, &shared_arc)
        ));
    }
}
