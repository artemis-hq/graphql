//! Optional conversions between [`Value`] and [`serde_json::Value`], enabled by
//! the `serde-json` crate feature.

use std::fmt;

use crate::map::OrderedMap;
use crate::value::Value;

/// Error returned when converting a [`Value`] into a [`serde_json::Value`]
/// fails because the value contains a variant that has no valid JSON
/// representation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonConversionError {
    /// GraphQL enum values ([`Value::Enum`]) are distinct from JSON strings.
    EnumValue(String),
    /// Non-finite floating-point numbers (`NaN`, `Infinity`, `-Infinity`)
    /// cannot be represented in JSON.
    NonFiniteFloat,
}

impl fmt::Display for JsonConversionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EnumValue(name) => {
                write!(f, "cannot convert GraphQL enum value `{name}` to JSON")
            }
            Self::NonFiniteFloat => f.write_str("cannot convert non-finite float to JSON"),
        }
    }
}

impl std::error::Error for JsonConversionError {}

#[inline]
fn number_to_value(number: &serde_json::Number) -> Value {
    if let Some(i) = number.as_i64() {
        Value::Int(i)
    } else if let Some(f) = number.as_f64() {
        Value::Float(f)
    } else {
        Value::Null
    }
}

impl Value {
    /// Convert a borrowed [`serde_json::Value`] into a [`Value`].
    ///
    /// Integers that fit in `i64` become [`Value::Int`]; all other JSON
    /// numbers become [`Value::Float`] (so integers above `i64::MAX` lose
    /// precision). A number with no finite `f64` form, possible only with
    /// `serde_json`'s `arbitrary_precision` feature, becomes [`Value::Null`].
    pub fn from_json_ref(value: &serde_json::Value) -> Self {
        match value {
            serde_json::Value::Null => Self::Null,
            serde_json::Value::Bool(b) => Self::Boolean(*b),
            serde_json::Value::Number(n) => number_to_value(n),
            serde_json::Value::String(s) => Self::String(s.clone()),
            serde_json::Value::Array(items) => {
                Self::List(items.iter().map(Self::from_json_ref).collect())
            }
            serde_json::Value::Object(map) => {
                let mut entries = Vec::with_capacity(map.len());
                for (k, v) in map {
                    entries.push((k.clone(), Self::from_json_ref(v)));
                }
                Self::Object(OrderedMap::from_unique_entries(entries))
            }
        }
    }
}

impl From<serde_json::Value> for Value {
    fn from(value: serde_json::Value) -> Self {
        match value {
            serde_json::Value::Null => Self::Null,
            serde_json::Value::Bool(b) => Self::Boolean(b),
            serde_json::Value::Number(n) => number_to_value(&n),
            serde_json::Value::String(s) => Self::String(s),
            serde_json::Value::Array(items) => {
                Self::List(items.into_iter().map(Self::from).collect())
            }
            serde_json::Value::Object(map) => {
                let mut entries = Vec::with_capacity(map.len());
                for (k, v) in map {
                    entries.push((k, Self::from(v)));
                }
                Self::Object(OrderedMap::from_unique_entries(entries))
            }
        }
    }
}

impl From<&serde_json::Value> for Value {
    #[inline]
    fn from(value: &serde_json::Value) -> Self {
        Self::from_json_ref(value)
    }
}

impl TryFrom<&Value> for serde_json::Value {
    type Error = JsonConversionError;

    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::Null => Ok(Self::Null),
            Value::Boolean(b) => Ok(Self::Bool(*b)),
            Value::Int(i) => Ok(Self::Number((*i).into())),
            Value::Float(f) => serde_json::Number::from_f64(*f)
                .map(Self::Number)
                .ok_or(JsonConversionError::NonFiniteFloat),
            Value::String(s) => Ok(Self::String(s.clone())),
            Value::SharedStr(s) => Ok(Self::String(s.as_ref().to_owned())),
            Value::Enum(e) => Err(JsonConversionError::EnumValue(e.clone())),
            Value::List(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(Self::try_from(item)?);
                }
                Ok(Self::Array(out))
            }
            Value::Object(map) => {
                let mut out = serde_json::Map::with_capacity(map.len());
                for (k, v) in map {
                    out.insert(k.clone(), Self::try_from(v)?);
                }
                Ok(Self::Object(out))
            }
            Value::Typed(obj) => {
                let map = obj.to_value_object();
                let mut out = serde_json::Map::with_capacity(map.len());
                for (k, v) in map {
                    out.insert(k, Self::try_from(v)?);
                }
                Ok(Self::Object(out))
            }
        }
    }
}

impl TryFrom<Value> for serde_json::Value {
    type Error = JsonConversionError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Null => Ok(Self::Null),
            Value::Boolean(b) => Ok(Self::Bool(b)),
            Value::Int(i) => Ok(Self::Number(i.into())),
            Value::Float(f) => serde_json::Number::from_f64(f)
                .map(Self::Number)
                .ok_or(JsonConversionError::NonFiniteFloat),
            Value::String(s) => Ok(Self::String(s)),
            Value::SharedStr(s) => Ok(Self::String(s.as_ref().to_owned())),
            Value::Enum(e) => Err(JsonConversionError::EnumValue(e)),
            Value::List(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(Self::try_from(item)?);
                }
                Ok(Self::Array(out))
            }
            Value::Object(map) => {
                let mut out = serde_json::Map::with_capacity(map.len());
                for (k, v) in map {
                    out.insert(k, Self::try_from(v)?);
                }
                Ok(Self::Object(out))
            }
            Value::Typed(obj) => {
                let map = obj.to_value_object();
                let mut out = serde_json::Map::with_capacity(map.len());
                for (k, v) in map {
                    out.insert(k, Self::try_from(v)?);
                }
                Ok(Self::Object(out))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Arc;

    use serde_json::json;

    use super::*;
    use crate::value::{ObjectField, TypedObject};

    struct SampleTyped {
        id: i64,
        title: String,
        active: bool,
        score: f64,
    }

    impl TypedObject for SampleTyped {
        fn type_name(&self) -> &'static str {
            "Sample"
        }

        fn field(&self, name: &str) -> Option<ObjectField<'_>> {
            match name {
                "id" => Some(ObjectField::Int(self.id)),
                "title" => Some(ObjectField::Str(&self.title)),
                "active" => Some(ObjectField::Boolean(self.active)),
                "score" => Some(ObjectField::Float(self.score)),
                _ => None,
            }
        }

        fn to_value_object(&self) -> OrderedMap<String, Value> {
            let mut map = OrderedMap::with_capacity(4);
            map.insert("id".to_owned(), Value::Int(self.id));
            map.insert("title".to_owned(), Value::String(self.title.clone()));
            map.insert("active".to_owned(), Value::Boolean(self.active));
            map.insert("score".to_owned(), Value::Float(self.score));
            map
        }

        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }

        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    struct TypedWithEnum;

    impl TypedObject for TypedWithEnum {
        fn type_name(&self) -> &'static str {
            "WithEnum"
        }

        fn field(&self, name: &str) -> Option<ObjectField<'_>> {
            (name == "status").then_some(ObjectField::Enum("ACTIVE"))
        }

        fn to_value_object(&self) -> OrderedMap<String, Value> {
            let mut map = OrderedMap::with_capacity(1);
            map.insert("status".to_owned(), Value::Enum("ACTIVE".to_owned()));
            map
        }

        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }

        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    #[test]
    fn round_trips_scalars_arrays_and_nested_objects() {
        let cases = [
            json!(null),
            json!(true),
            json!(false),
            json!(0),
            json!(-42),
            json!(i64::MIN),
            json!(i64::MAX),
            json!(0.5),
            json!(-12.75),
            json!("hello 🌍\n\"\\"),
            json!([]),
            json!({}),
            json!([null, true, 1, 2.5, "x", [3, {"k": "v"}]]),
            json!({
                "null": null,
                "bool": true,
                "int": 99,
                "float": 3.25,
                "str": "artemis",
                "nested": {
                    "list": [1, 2, {"deep": [false, null]}]
                }
            }),
        ];

        for orig in cases {
            let from_ref = Value::from_json_ref(&orig);
            let from_ref_trait = Value::from(&orig);
            let from_owned = Value::from(orig.clone());
            assert_eq!(from_ref, from_owned);
            assert_eq!(from_ref_trait, from_owned);

            let back_ref = serde_json::Value::try_from(&from_owned).expect("ref conversion");
            let back_owned = serde_json::Value::try_from(from_owned).expect("owned conversion");
            assert_eq!(back_ref, orig);
            assert_eq!(back_owned, orig);
        }
    }

    #[test]
    fn converts_u64_above_i64_max_to_float() {
        let big = serde_json::Value::Number(serde_json::Number::from(u64::MAX));
        let val = Value::from(big.clone());
        assert!(matches!(val, Value::Float(f) if f.is_finite()));
        let val_ref = Value::from_json_ref(&big);
        assert_eq!(val, val_ref);
    }

    #[test]
    fn converts_u64_within_i64_range_to_int() {
        let n = serde_json::Value::Number(serde_json::Number::from(i64::MAX as u64));
        assert_eq!(Value::from(n.clone()), Value::Int(i64::MAX));
        assert_eq!(Value::from_json_ref(&n), Value::Int(i64::MAX));
    }

    #[test]
    fn preserves_negative_zero() {
        let neg_zero = json!(-0.0);
        let val = Value::from(neg_zero.clone());
        assert!(matches!(val, Value::Float(f) if f == 0.0 && f.is_sign_negative()));
        let back = serde_json::Value::try_from(&val).unwrap();
        assert!(back.as_f64().is_some_and(f64::is_sign_negative));
        assert_eq!(back, neg_zero);
    }

    #[test]
    fn converts_typed_objects_nested_in_lists_and_objects() {
        let typed = || {
            Value::Typed(Arc::new(SampleTyped {
                id: 1,
                title: "T".to_owned(),
                active: false,
                score: 0.5,
            }))
        };
        let nested = Value::object([("items", Value::List(vec![typed(), Value::Null]))]);
        let expected = json!({
            "items": [{"id": 1, "title": "T", "active": false, "score": 0.5}, null]
        });
        assert_eq!(serde_json::Value::try_from(&nested).unwrap(), expected);
        assert_eq!(serde_json::Value::try_from(nested).unwrap(), expected);
    }

    #[test]
    fn converts_value_typed_via_to_value_object() {
        let typed = Value::Typed(Arc::new(SampleTyped {
            id: 7,
            title: "Dune".to_owned(),
            active: true,
            score: 9.5,
        }));
        let expected = json!({
            "id": 7,
            "title": "Dune",
            "active": true,
            "score": 9.5,
        });
        assert_eq!(serde_json::Value::try_from(&typed).unwrap(), expected);
        assert_eq!(serde_json::Value::try_from(typed).unwrap(), expected);
    }

    #[test]
    fn rejects_enum_values_and_non_finite_floats() {
        let enum_val = Value::Enum("IN_STOCK".to_owned());
        assert_eq!(
            serde_json::Value::try_from(&enum_val),
            Err(JsonConversionError::EnumValue("IN_STOCK".to_owned()))
        );
        assert_eq!(
            serde_json::Value::try_from(enum_val),
            Err(JsonConversionError::EnumValue("IN_STOCK".to_owned()))
        );

        let nested_enum = Value::object([("items", Value::List(vec![Value::Enum("A".into())]))]);
        assert_eq!(
            serde_json::Value::try_from(&nested_enum),
            Err(JsonConversionError::EnumValue("A".to_owned()))
        );
        assert_eq!(
            serde_json::Value::try_from(nested_enum),
            Err(JsonConversionError::EnumValue("A".to_owned()))
        );

        let typed_enum = Value::Typed(Arc::new(TypedWithEnum));
        assert_eq!(
            serde_json::Value::try_from(&typed_enum),
            Err(JsonConversionError::EnumValue("ACTIVE".to_owned()))
        );
        assert_eq!(
            serde_json::Value::try_from(typed_enum),
            Err(JsonConversionError::EnumValue("ACTIVE".to_owned()))
        );

        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let v = Value::Float(bad);
            assert_eq!(
                serde_json::Value::try_from(&v),
                Err(JsonConversionError::NonFiniteFloat)
            );
            assert_eq!(
                serde_json::Value::try_from(v),
                Err(JsonConversionError::NonFiniteFloat)
            );

            let nested = Value::object([("f", Value::Float(bad))]);
            assert_eq!(
                serde_json::Value::try_from(&nested),
                Err(JsonConversionError::NonFiniteFloat)
            );
            assert_eq!(
                serde_json::Value::try_from(nested),
                Err(JsonConversionError::NonFiniteFloat)
            );
        }

        assert!(
            JsonConversionError::EnumValue("X".into())
                .to_string()
                .contains('X')
        );
        assert!(
            JsonConversionError::NonFiniteFloat
                .to_string()
                .contains("non-finite")
        );
    }

    #[test]
    fn converts_shared_str_to_serde_json_string() {
        let shared = Value::shared_str("hello 🌍\n\"\\");
        let expected = json!("hello 🌍\n\"\\");
        assert_eq!(serde_json::Value::try_from(&shared).unwrap(), expected);
        assert_eq!(serde_json::Value::try_from(shared).unwrap(), expected);

        let nested = Value::object([
            ("s", Value::shared_str("nested")),
            ("arr", Value::List(vec![Value::shared_str("item")])),
        ]);
        let expected_nested = json!({"s": "nested", "arr": ["item"]});
        assert_eq!(
            serde_json::Value::try_from(&nested).unwrap(),
            expected_nested
        );
        assert_eq!(
            serde_json::Value::try_from(nested).unwrap(),
            expected_nested
        );
    }
}
