//! Conversions between Rust types and GraphQL [`Value`]s for resolver
//! arguments ([`FromValue`]) and results ([`IntoValue`]).
//!
//! Implement these for your own types to return them from resolvers and
//! read them from arguments; `artemis-schema-first` derives them and
//! `artemis-codegenerator` generates them. See the
//! [built-in scalar mapping](crate#built-in-scalar-mapping) for the
//! shared scalar types ([`crate::Id`] and the five `Int` integer types).

use std::borrow::Cow;
use std::sync::Arc;

use artemis_core::{ObjectField, OrderedMap, TypedObject, Value};

use crate::error::{Error, InputFault, codes};

/// Read a Rust value from a coerced GraphQL input value.
///
/// Arguments reaching a resolver are already coerced against the schema, so
/// built-in conversions only fail when the Rust type does not match the schema
/// type — reported as a public `BAD_USER_INPUT` error with the expected type.
///
/// In custom implementations, return [`Error::new`] for invalid client input
/// so argument and field wrappers ([`crate::Ctx::arg`], [`input_field`],
/// [`crate::representation_field`], [`crate::DirectiveSite::arg`]) attach the
/// argument or dotted field path with `BAD_USER_INPUT`. Internal errors
/// returned via `?` (where [`Error::is_internal`] is `true`) are preserved
/// unchanged by all wrappers so they route through [`crate::ErrorPolicy`]
/// instead of leaking internal details as `BAD_USER_INPUT`.
pub trait FromValue: Sized {
    /// Convert `value` (possibly `Value::Null`).
    fn from_value(value: &Value) -> Result<Self, Error>;

    /// Convert an [`ObjectField`] read off a [`TypedObject`] directly without
    /// materializing and re-cloning an intermediate [`Value`].
    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Value(v) => Self::from_value(v),
            other => Self::from_value(&other.into_value()),
        }
    }

    /// The value used when the argument or field is absent entirely
    /// (`None` means "absent is an error").
    fn absent() -> Option<Self> {
        None
    }
}

#[cold]
#[inline(never)]
pub(crate) fn mismatch_field(expected: &str, field: &ObjectField<'_>) -> Error {
    let got = match field {
        ObjectField::Null => "null",
        ObjectField::Boolean(_) => "Boolean",
        ObjectField::Int(_) => "Int",
        ObjectField::Float(_) => "Float",
        ObjectField::Str(_) | ObjectField::SharedStr(_) => "String",
        ObjectField::Enum(_) => "enum value",
        ObjectField::Value(v) => return mismatch(expected, v),
        ObjectField::Owned(v) => return mismatch(expected, v),
    };
    Error::new(format!("expected {expected}, found {got}")).with_code(codes::BAD_USER_INPUT)
}

#[cold]
#[inline(never)]
pub(crate) fn mismatch(expected: &str, value: &Value) -> Error {
    let got = match value {
        Value::Null => "null",
        Value::Boolean(_) => "Boolean",
        Value::Int(_) => "Int",
        Value::Float(_) => "Float",
        Value::String(_) | Value::SharedStr(_) => "String",
        Value::Enum(_) => "enum value",
        Value::List(_) => "list",
        Value::Object(_) | Value::Typed(_) => "object",
    };
    Error::new(format!("expected {expected}, found {got}")).with_code(codes::BAD_USER_INPUT)
}

impl FromValue for Value {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        Ok(value.clone())
    }

    #[inline]
    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        Ok(field.into_value())
    }

    #[inline]
    fn absent() -> Option<Self> {
        Some(Self::Null)
    }
}

impl FromValue for bool {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        value.as_bool().ok_or_else(|| mismatch("Boolean", value))
    }

    #[inline]
    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Boolean(b) => Ok(b),
            ObjectField::Value(v) => Self::from_value(v),
            ObjectField::Owned(v) => Self::from_value(&v),
            other => Err(mismatch_field("Boolean", &other)),
        }
    }
}

impl FromValue for i64 {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        value.as_i64().ok_or_else(|| mismatch("Int", value))
    }

    #[inline]
    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Int(i) => Ok(i),
            ObjectField::Value(v) => Self::from_value(v),
            ObjectField::Owned(v) => Self::from_value(&v),
            other => Err(mismatch_field("Int", &other)),
        }
    }
}

impl FromValue for i32 {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        value
            .as_i32()
            .ok_or_else(|| mismatch("Int (32-bit)", value))
    }

    #[inline]
    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Int(i) => {
                Self::try_from(i).map_err(|_| mismatch_field("Int (32-bit)", &ObjectField::Int(i)))
            }
            ObjectField::Value(v) => Self::from_value(v),
            ObjectField::Owned(v) => Self::from_value(&v),
            other => Err(mismatch_field("Int (32-bit)", &other)),
        }
    }
}

impl FromValue for u32 {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        value
            .as_i64()
            .and_then(|i| u32::try_from(i).ok())
            .ok_or_else(|| mismatch("non-negative Int", value))
    }

    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Int(i) => Self::try_from(i)
                .map_err(|_| mismatch_field("non-negative Int", &ObjectField::Int(i))),
            ObjectField::Value(v) => Self::from_value(v),
            ObjectField::Owned(v) => Self::from_value(&v),
            other => Err(mismatch_field("non-negative Int", &other)),
        }
    }
}

impl FromValue for u64 {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        value
            .as_i64()
            .and_then(|i| u64::try_from(i).ok())
            .ok_or_else(|| mismatch("non-negative Int", value))
    }

    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Int(i) => Self::try_from(i)
                .map_err(|_| mismatch_field("non-negative Int", &ObjectField::Int(i))),
            ObjectField::Value(v) => Self::from_value(v),
            ObjectField::Owned(v) => Self::from_value(&v),
            other => Err(mismatch_field("non-negative Int", &other)),
        }
    }
}

impl FromValue for usize {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        value
            .as_i64()
            .and_then(|i| usize::try_from(i).ok())
            .ok_or_else(|| mismatch("non-negative Int", value))
    }

    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Int(i) => Self::try_from(i)
                .map_err(|_| mismatch_field("non-negative Int", &ObjectField::Int(i))),
            ObjectField::Value(v) => Self::from_value(v),
            ObjectField::Owned(v) => Self::from_value(&v),
            other => Err(mismatch_field("non-negative Int", &other)),
        }
    }
}

impl FromValue for f64 {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        value.as_f64().ok_or_else(|| mismatch("Float", value))
    }

    #[inline]
    #[allow(clippy::cast_precision_loss)]
    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Float(f) => Ok(f),
            ObjectField::Int(i) => Ok(i as Self),
            ObjectField::Value(v) => Self::from_value(v),
            ObjectField::Owned(v) => Self::from_value(&v),
            other => Err(mismatch_field("Float", &other)),
        }
    }
}

impl FromValue for String {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        value
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| mismatch("String", value))
    }

    #[inline]
    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Str(s) | ObjectField::Enum(s) => Ok(s.to_owned()),
            ObjectField::SharedStr(s) => Ok(s.as_ref().to_owned()),
            ObjectField::Owned(Value::String(s) | Value::Enum(s)) => Ok(s),
            ObjectField::Owned(Value::SharedStr(s)) => Ok((*s).to_owned()),
            ObjectField::Value(v) => Self::from_value(v),
            ObjectField::Owned(ref v) => Err(mismatch("String", v)),
            other => Err(mismatch_field("String", &other)),
        }
    }
}

impl FromValue for Arc<str> {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::SharedStr(s) => Ok(Arc::clone(s)),
            Value::String(s) | Value::Enum(s) => Ok(Self::from(s.as_str())),
            _ => Err(mismatch("String", value)),
        }
    }

    #[inline]
    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::SharedStr(s) => Ok(Arc::clone(s)),
            ObjectField::Owned(Value::SharedStr(s)) => Ok(s),
            ObjectField::Str(s) | ObjectField::Enum(s) => Ok(Self::from(s)),
            ObjectField::Owned(Value::String(s) | Value::Enum(s)) => Ok(Self::from(s)),
            ObjectField::Value(v) => Self::from_value(v),
            ObjectField::Owned(ref v) => Err(mismatch("String", v)),
            other => Err(mismatch_field("String", &other)),
        }
    }
}

impl<T: FromValue> FromValue for Option<T> {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        if value.is_null() {
            Ok(None)
        } else {
            T::from_value(value).map(Some)
        }
    }

    #[inline]
    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Null | ObjectField::Owned(Value::Null) => Ok(None),
            ObjectField::Value(v) if v.is_null() => Ok(None),
            other => T::from_object_field(other).map(Some),
        }
    }

    #[inline]
    fn absent() -> Option<Self> {
        Some(None)
    }
}

impl<T: FromValue> FromValue for Vec<T> {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::List(items) => items.iter().map(T::from_value).collect(),
            // Input coercion wraps single values into lists already; accept
            // a bare value for resolvers called outside the executor.
            Value::Null => Err(mismatch("list", value)),
            other => Ok(vec![T::from_value(other)?]),
        }
    }

    #[inline]
    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Owned(Value::List(items)) => items
                .into_iter()
                .map(|v| T::from_object_field(ObjectField::Owned(v)))
                .collect(),
            ObjectField::Owned(Value::Null) | ObjectField::Null => {
                Err(mismatch_field("list", &ObjectField::Null))
            }
            ObjectField::Value(v) => Self::from_value(v),
            other => Ok(vec![T::from_object_field(other)?]),
        }
    }
}

impl FromValue for OrderedMap<String, Value> {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        value
            .as_object()
            .cloned()
            .ok_or_else(|| mismatch("input object", value))
    }

    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Owned(Value::Object(map)) => Ok(map),
            ObjectField::Value(v) => Self::from_value(v),
            ObjectField::Owned(ref v) => Err(mismatch("input object", v)),
            other => Err(mismatch_field("input object", &other)),
        }
    }
}

static NULL_VALUE: Value = Value::Null;

/// Borrow a typed value from a GraphQL [`Value`] without allocating.
///
/// Mirrors [`FromValue`] for borrowed types (`&'a str`, `&'a Value`,
/// `&'a [Value]`, `&'a OrderedMap<String, Value>`, and `Option<T>` wrapping
/// any of them), used by [`input_field_ref`], [`crate::Ctx::parent_field_ref`],
/// [`crate::Ctx::arg_ref`], and [`crate::representation_field_ref`].
///
/// As with [`FromValue`], public errors ([`Error::new`]) are wrapped with the
/// argument or dotted field path and `BAD_USER_INPUT`, while internal errors
/// returned via `?` ([`Error::is_internal`]) pass through unchanged to
/// [`crate::ErrorPolicy`].
pub trait FromValueRef<'a>: Sized {
    /// Borrow `Self` from `value` (possibly `Value::Null`).
    fn from_value_ref(value: &'a Value) -> Result<Self, Error>;

    /// Borrow `Self` from an [`ObjectField`] read off a [`TypedObject`].
    fn from_object_field(field: ObjectField<'a>) -> Result<Self, Error> {
        match field {
            ObjectField::Value(v) => Self::from_value_ref(v),
            ObjectField::Null => Self::from_value_ref(&NULL_VALUE),
            other => Err(mismatch("borrowed value", &other.into_value())),
        }
    }

    /// The value used when the argument or field is absent entirely
    /// (`None` means "absent is an error").
    fn absent() -> Option<Self> {
        None
    }
}

impl<'a> FromValueRef<'a> for &'a Value {
    #[inline]
    fn from_value_ref(value: &'a Value) -> Result<Self, Error> {
        Ok(value)
    }

    #[inline]
    fn absent() -> Option<Self> {
        Some(&NULL_VALUE)
    }
}

impl<'a> FromValueRef<'a> for &'a str {
    #[inline]
    fn from_value_ref(value: &'a Value) -> Result<Self, Error> {
        value.as_str().ok_or_else(|| mismatch("String", value))
    }

    #[inline]
    fn from_object_field(field: ObjectField<'a>) -> Result<Self, Error> {
        match field {
            ObjectField::Str(s) | ObjectField::Enum(s) => Ok(s),
            ObjectField::SharedStr(s) => Ok(s.as_ref()),
            ObjectField::Value(v) => Self::from_value_ref(v),
            other => Err(mismatch("String", &other.into_value())),
        }
    }
}

impl<'a> FromValueRef<'a> for &'a [Value] {
    #[inline]
    fn from_value_ref(value: &'a Value) -> Result<Self, Error> {
        value.as_list().ok_or_else(|| mismatch("list", value))
    }
}

impl<'a> FromValueRef<'a> for &'a OrderedMap<String, Value> {
    #[inline]
    fn from_value_ref(value: &'a Value) -> Result<Self, Error> {
        value
            .as_object()
            .ok_or_else(|| mismatch("input object", value))
    }
}

impl<'a, T: FromValueRef<'a>> FromValueRef<'a> for Option<T> {
    #[inline]
    fn from_value_ref(value: &'a Value) -> Result<Self, Error> {
        if value.is_null() {
            Ok(None)
        } else {
            T::from_value_ref(value).map(Some)
        }
    }

    #[inline]
    fn from_object_field(field: ObjectField<'a>) -> Result<Self, Error> {
        match field {
            ObjectField::Null => Ok(None),
            ObjectField::Value(v) if v.is_null() => Ok(None),
            other => T::from_object_field(other).map(Some),
        }
    }

    #[inline]
    fn absent() -> Option<Self> {
        Some(None)
    }
}

#[cold]
#[inline(never)]
fn mismatch_named(kind: &str, name: &str, value: &Value) -> Error {
    mismatch(&format!("{kind} {name}"), value)
}

#[cold]
#[inline(never)]
fn field_error(type_name: &str, field: &str, e: Error) -> Error {
    if e.is_internal() {
        return e;
    }
    Error::input(
        format!("{type_name}.{field}: {e}"),
        InputFault::at_field(field, &e),
    )
}

#[cold]
#[inline(never)]
fn missing_field(type_name: &str, field: &str) -> Error {
    Error::input(
        format!("{type_name}.{field} is missing"),
        InputFault::Missing {
            path: field.to_owned(),
        },
    )
}

/// The fields of an input object value of type `type_name` (also used for
/// federation representations), or a `BAD_USER_INPUT` error naming the
/// type when `value` is not an object.
///
/// With [`input_field`] this is what a hand-written [`FromValue`] for an
/// input object looks like — and what `#[derive(InputObject)]` generates:
///
/// ```
/// use artemis_server::{Error, FromValue, Value, input_field, input_field_or_else, input_object};
///
/// struct Range {
///     from: i64,
///     to: Option<i64>,
///     step: i64,
/// }
///
/// impl FromValue for Range {
///     fn from_value(value: &Value) -> Result<Self, Error> {
///         let object = input_object(value, "Range")?;
///         Ok(Self {
///             from: input_field(object, "Range", "from")?,
///             to: input_field(object, "Range", "to")?,
///             step: input_field_or_else(object, "Range", "step", || 1)?,
///         })
///     }
/// }
///
/// let range = Range::from_value(&Value::object([("from", Value::Int(3))])).unwrap();
/// assert_eq!((range.from, range.to, range.step), (3, None, 1));
/// let err = Range::from_value(&Value::object([("to", Value::Int(3))])).err().unwrap();
/// assert_eq!(err.to_string(), "Range.from is missing");
/// ```
#[inline]
pub fn input_object<'a>(
    value: &'a Value,
    type_name: &str,
) -> Result<&'a OrderedMap<String, Value>, Error> {
    value
        .as_object()
        .ok_or_else(|| mismatch_named("input object", type_name, value))
}

/// Field `field` of an input object (see [`input_object`]) converted to
/// `T`. An absent field uses [`FromValue::absent`] (`None` for `Option`),
/// and is an error otherwise; public conversion errors name `type_name.field`
/// with `BAD_USER_INPUT`, while internal errors returned via `?`
/// ([`Error::is_internal`]) pass through unchanged so they route through
/// [`crate::ErrorPolicy`].
#[inline]
pub fn input_field<T: FromValue>(
    object: &OrderedMap<String, Value>,
    type_name: &str,
    field: &str,
) -> Result<T, Error> {
    match object.get(field) {
        Some(v) => T::from_value(v).map_err(|e| field_error(type_name, field, e)),
        None => T::absent().ok_or_else(|| missing_field(type_name, field)),
    }
}

/// Field `field` of an object value (either [`Value::Object`] or
/// [`Value::Typed`]) converted to `T`. An absent field uses
/// [`FromValue::absent`] (`None` for `Option`), and is an error otherwise;
/// public conversion errors name `type_name.field` with `BAD_USER_INPUT`,
/// while internal errors ([`Error::is_internal`]) pass through unchanged.
#[inline]
pub fn object_field<T: FromValue>(value: &Value, type_name: &str, field: &str) -> Result<T, Error> {
    match value.field(field) {
        Some(f) => T::from_object_field(f).map_err(|e| field_error(type_name, field, e)),
        None => T::absent().ok_or_else(|| missing_field(type_name, field)),
    }
}

/// Like [`input_field`], borrowing `T` directly from `object` without
/// allocating (see [`FromValueRef`]).
///
/// ```
/// use artemis_server::{Value, input_field_ref, input_object};
///
/// let value = Value::object([("name", Value::from("Ada"))]);
/// let object = input_object(&value, "User").unwrap();
/// assert_eq!(input_field_ref::<&str>(object, "User", "name").unwrap(), "Ada");
/// assert_eq!(input_field_ref::<Option<&str>>(object, "User", "nick").unwrap(), None);
/// ```
#[inline]
pub fn input_field_ref<'a, T: FromValueRef<'a>>(
    object: &'a OrderedMap<String, Value>,
    type_name: &str,
    field: &str,
) -> Result<T, Error> {
    match object.get(field) {
        Some(v) => T::from_value_ref(v).map_err(|e| field_error(type_name, field, e)),
        None => T::absent().ok_or_else(|| missing_field(type_name, field)),
    }
}

/// Like [`input_field`], with `absent` supplying the value of a field
/// that is not present (a Rust-side default).
#[inline]
pub fn input_field_or_else<T: FromValue>(
    object: &OrderedMap<String, Value>,
    type_name: &str,
    field: &str,
    absent: impl FnOnce() -> T,
) -> Result<T, Error> {
    match object.get(field) {
        Some(v) => T::from_value(v).map_err(|e| field_error(type_name, field, e)),
        None => Ok(absent()),
    }
}

/// The name of an enum value of type `enum_type` (input coercion produces
/// [`Value::Enum`]; [`Value::String`] and [`Value::SharedStr`] are accepted too), or a
/// `BAD_USER_INPUT` error.
///
/// ```
/// use artemis_server::{Error, FromValue, IntoValue, Value, enum_value, unknown_enum_value};
///
/// enum Color { Red, Green }
///
/// impl FromValue for Color {
///     fn from_value(value: &Value) -> Result<Self, Error> {
///         match enum_value(value, "Color")? {
///             "RED" => Ok(Self::Red),
///             "GREEN" => Ok(Self::Green),
///             other => Err(unknown_enum_value("Color", other)),
///         }
///     }
/// }
///
/// impl IntoValue for Color {
///     fn into_value(self) -> Value {
///         Value::Enum(match self { Self::Red => "RED", Self::Green => "GREEN" }.to_owned())
///     }
/// }
///
/// assert!(matches!(Color::from_value(&Value::Enum("RED".into())), Ok(Color::Red)));
/// let err = Color::from_value(&Value::Enum("BLUE".into())).err().unwrap();
/// assert_eq!(err.to_string(), "\"BLUE\" is not a value of enum Color");
/// ```
#[inline]
pub fn enum_value<'a>(value: &'a Value, enum_type: &str) -> Result<&'a str, Error> {
    value
        .as_str()
        .ok_or_else(|| mismatch_named("enum", enum_type, value))
}

/// The error for a name that is not a value of enum `enum_type`.
#[cold]
#[inline(never)]
pub fn unknown_enum_value(enum_type: &str, name: &str) -> Error {
    Error::new(format!("\"{name}\" is not a value of enum {enum_type}"))
        .with_code(codes::BAD_USER_INPUT)
}

/// Convert a resolver result into a GraphQL [`Value`].
pub trait IntoValue {
    /// Convert `self`.
    fn into_value(self) -> Value;
}

impl IntoValue for Value {
    #[inline]
    fn into_value(self) -> Value {
        self
    }
}

impl IntoValue for () {
    #[inline]
    fn into_value(self) -> Value {
        Value::Null
    }
}

impl IntoValue for bool {
    #[inline]
    fn into_value(self) -> Value {
        Value::Boolean(self)
    }
}

impl IntoValue for i32 {
    #[inline]
    fn into_value(self) -> Value {
        Value::Int(i64::from(self))
    }
}

impl IntoValue for i64 {
    #[inline]
    fn into_value(self) -> Value {
        Value::Int(self)
    }
}

impl IntoValue for u32 {
    #[inline]
    fn into_value(self) -> Value {
        Value::Int(i64::from(self))
    }
}

/// Values above `i64::MAX` saturate (and then fail `Int` range checks).
impl IntoValue for u64 {
    #[inline]
    fn into_value(self) -> Value {
        Value::Int(i64::try_from(self).unwrap_or(i64::MAX))
    }
}

/// Values above `i64::MAX` saturate (and then fail `Int` range checks).
impl IntoValue for usize {
    #[inline]
    fn into_value(self) -> Value {
        Value::Int(i64::try_from(self).unwrap_or(i64::MAX))
    }
}

impl IntoValue for f64 {
    #[inline]
    fn into_value(self) -> Value {
        Value::Float(self)
    }
}

impl IntoValue for String {
    #[inline]
    fn into_value(self) -> Value {
        Value::String(self)
    }
}

impl IntoValue for &str {
    #[inline]
    fn into_value(self) -> Value {
        Value::String(self.to_owned())
    }
}

impl<T: IntoValue> IntoValue for Option<T> {
    #[inline]
    fn into_value(self) -> Value {
        self.map_or(Value::Null, IntoValue::into_value)
    }
}

impl<T: IntoValue> IntoValue for Vec<T> {
    #[inline]
    fn into_value(self) -> Value {
        Value::List(self.into_iter().map(IntoValue::into_value).collect())
    }
}

impl IntoValue for OrderedMap<String, Value> {
    #[inline]
    fn into_value(self) -> Value {
        Value::Object(self)
    }
}

impl IntoValue for Cow<'_, str> {
    #[inline]
    fn into_value(self) -> Value {
        Value::String(self.into_owned())
    }
}

impl IntoValue for Arc<str> {
    #[inline]
    fn into_value(self) -> Value {
        Value::SharedStr(self)
    }
}

impl<T: TypedObject + 'static> IntoValue for Arc<T> {
    #[inline]
    fn into_value(self) -> Value {
        Value::Typed(self)
    }
}

/// Borrow or materialize a struct field for [`TypedObject::field`].
///
/// Built-in scalars borrow directly into [`ObjectField`] with zero heap
/// allocations; `#[derive(SimpleObject)]`, `#[derive(Enum)]` and
/// `#[derive(Scalar)]` implement this automatically.
pub trait AsFieldValue {
    /// Read `self` as an [`ObjectField`].
    fn as_field_value(&self) -> ObjectField<'_>;
}

impl AsFieldValue for Value {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Value(self)
    }
}

impl AsFieldValue for () {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Null
    }
}

impl AsFieldValue for bool {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Boolean(*self)
    }
}

impl AsFieldValue for i32 {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Int(i64::from(*self))
    }
}

impl AsFieldValue for i64 {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Int(*self)
    }
}

impl AsFieldValue for u32 {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Int(i64::from(*self))
    }
}

impl AsFieldValue for u64 {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Int(i64::try_from(*self).unwrap_or(i64::MAX))
    }
}

impl AsFieldValue for usize {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Int(i64::try_from(*self).unwrap_or(i64::MAX))
    }
}

impl AsFieldValue for f64 {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Float(*self)
    }
}

impl AsFieldValue for String {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Str(self.as_str())
    }
}

impl AsFieldValue for &str {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Str(self)
    }
}

impl AsFieldValue for Cow<'_, str> {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Str(self.as_ref())
    }
}

impl AsFieldValue for Arc<str> {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::SharedStr(self)
    }
}

impl<T: AsFieldValue> AsFieldValue for Option<T> {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        match self {
            Some(v) => v.as_field_value(),
            None => ObjectField::Null,
        }
    }
}

impl<T: AsFieldValue> AsFieldValue for Vec<T> {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Owned(Value::List(
            self.iter()
                .map(|x| x.as_field_value().into_value())
                .collect(),
        ))
    }
}

impl<T: AsFieldValue> AsFieldValue for Box<T> {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        (**self).as_field_value()
    }
}

impl<T: TypedObject + 'static> AsFieldValue for Arc<T> {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        let arc: Arc<T> = Arc::clone(self);
        ObjectField::Owned(Value::Typed(arc))
    }
}

impl AsFieldValue for OrderedMap<String, Value> {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Owned(Value::Object(self.clone()))
    }
}

/// Move a field's owned data into a [`Value`] without cloning when the
/// executor owns the sole `Arc` reference to the parent [`TypedObject`].
pub trait TakeFieldValue {
    /// Move `self`'s value out (leaving an empty/default placeholder).
    fn take_field_value(&mut self) -> Value;
}

impl TakeFieldValue for Value {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        std::mem::replace(self, Value::Null)
    }
}

impl TakeFieldValue for () {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::Null
    }
}

impl TakeFieldValue for bool {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::Boolean(*self)
    }
}

impl TakeFieldValue for i32 {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::Int(i64::from(*self))
    }
}

impl TakeFieldValue for i64 {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::Int(*self)
    }
}

impl TakeFieldValue for u32 {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::Int(i64::from(*self))
    }
}

impl TakeFieldValue for u64 {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::Int(i64::try_from(*self).unwrap_or(i64::MAX))
    }
}

impl TakeFieldValue for usize {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::Int(i64::try_from(*self).unwrap_or(i64::MAX))
    }
}

impl TakeFieldValue for f64 {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::Float(*self)
    }
}

impl TakeFieldValue for String {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::String(std::mem::take(self))
    }
}

impl TakeFieldValue for &str {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::String((*self).to_owned())
    }
}

impl TakeFieldValue for Cow<'_, str> {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::String(std::mem::replace(self, Cow::Borrowed("")).into_owned())
    }
}

impl TakeFieldValue for Arc<str> {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::SharedStr(Arc::clone(self))
    }
}

impl<T: IntoValue> TakeFieldValue for Option<T> {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        self.take().map_or(Value::Null, IntoValue::into_value)
    }
}

impl<T: IntoValue> TakeFieldValue for Vec<T> {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::List(
            std::mem::take(self)
                .into_iter()
                .map(IntoValue::into_value)
                .collect(),
        )
    }
}

impl<T: TakeFieldValue> TakeFieldValue for Box<T> {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        (**self).take_field_value()
    }
}

impl<T: TypedObject + 'static> TakeFieldValue for Arc<T> {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        let arc: Arc<T> = Arc::clone(self);
        Value::Typed(arc)
    }
}

impl TakeFieldValue for OrderedMap<String, Value> {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::Object(std::mem::take(self))
    }
}

#[cfg(feature = "serde-json")]
impl FromValue for serde_json::Value {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        Self::try_from(value)
            .map_err(|e| Error::new(e.to_string()).with_code(codes::BAD_USER_INPUT))
    }

    #[inline]
    fn absent() -> Option<Self> {
        Some(Self::Null)
    }
}

#[cfg(feature = "serde-json")]
impl IntoValue for serde_json::Value {
    #[inline]
    fn into_value(self) -> Value {
        Value::from(self)
    }
}

#[cfg(feature = "serde-json")]
impl AsFieldValue for serde_json::Value {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        match self {
            Self::Null => ObjectField::Null,
            Self::Bool(b) => ObjectField::Boolean(*b),
            Self::Number(n) => {
                if let Some(i) = n.as_i64() {
                    ObjectField::Int(i)
                } else if let Some(f) = n.as_f64() {
                    ObjectField::Float(f)
                } else {
                    ObjectField::Null
                }
            }
            Self::String(s) => ObjectField::Str(s.as_str()),
            Self::Array(_) | Self::Object(_) => ObjectField::Owned(Value::from_json_ref(self)),
        }
    }
}

#[cfg(feature = "serde-json")]
impl TakeFieldValue for serde_json::Value {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::from(std::mem::take(self))
    }
}

#[cfg(test)]
mod shared_str_tests {
    use super::*;
    use crate::Id;

    fn assert_io<T: crate::schema::InputType + crate::schema::OutputType>() {}

    #[test]
    fn arc_str_and_shared_str_conversions_round_trip() {
        let arc: Arc<str> = Arc::from("shared-leaf");
        let val = Arc::clone(&arc).into_value();
        assert!(matches!(&val, Value::SharedStr(a) if Arc::ptr_eq(a, &arc)));

        // FromValue for Arc<str> clones the Arc with zero heap copy.
        let extracted = Arc::<str>::from_value(&val).unwrap();
        assert!(Arc::ptr_eq(&arc, &extracted));
        assert_eq!(String::from_value(&val).unwrap(), "shared-leaf");
        assert_eq!(<&str>::from_value_ref(&val).unwrap(), "shared-leaf");
        assert_eq!(enum_value(&val, "Color").unwrap(), "shared-leaf");
        assert_eq!(Id::from_value(&val).unwrap(), Id::from("shared-leaf"));

        // AsFieldValue borrows without bumping refcount; from_object_field handles both Arc and &str.
        let count_before = Arc::strong_count(&arc);
        let field = arc.as_field_value();
        assert!(matches!(field, ObjectField::SharedStr(_)));
        assert_eq!(Arc::strong_count(&arc), count_before);
        assert_eq!(<&str>::from_object_field(field).unwrap(), "shared-leaf");
        assert_eq!(Arc::strong_count(&arc), count_before);
        assert_eq!(
            Option::<&str>::from_object_field(arc.as_field_value()).unwrap(),
            Some("shared-leaf")
        );
        assert_eq!(Arc::strong_count(&arc), count_before);

        let from_field = Arc::<str>::from_object_field(arc.as_field_value()).unwrap();
        assert!(Arc::ptr_eq(&arc, &from_field));
        assert_eq!(
            String::from_object_field(arc.as_field_value()).unwrap(),
            "shared-leaf"
        );
        assert_eq!(
            Id::from_object_field(arc.as_field_value()).unwrap(),
            Id::from("shared-leaf")
        );

        // Owned ObjectField::Owned(Value::SharedStr(..)) paths preserve Arc for Arc<str>
        // and convert cleanly for String and Id.
        let owned_from_arc =
            Arc::<str>::from_object_field(ObjectField::Owned(Value::SharedStr(Arc::clone(&arc))))
                .unwrap();
        assert!(Arc::ptr_eq(&arc, &owned_from_arc));
        assert_eq!(
            String::from_object_field(ObjectField::Owned(Value::SharedStr(Arc::clone(&arc))))
                .unwrap(),
            "shared-leaf"
        );
        assert_eq!(
            Id::from_object_field(ObjectField::Owned(Value::SharedStr(Arc::clone(&arc)))).unwrap(),
            Id::from("shared-leaf")
        );

        // Schema type traits for Arc<str> map to GraphQL String (input + output).
        assert_io::<Arc<str>>();
        assert_eq!(
            <Arc<str> as crate::schema::GraphQLType>::SDL_TYPE_NAME,
            Some("String")
        );
        assert_eq!(
            <Arc<str> as crate::schema::GraphQLType>::type_name(),
            "String"
        );

        let mut mutable_arc = Arc::clone(&arc);
        let taken = mutable_arc.take_field_value();
        assert!(matches!(&taken, Value::SharedStr(a) if Arc::ptr_eq(a, &arc)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vec_from_object_field_handles_owned_borrowed_null_and_single() {
        let owned = ObjectField::Owned(Value::List(vec![
            Value::String("a".to_owned()),
            Value::String("b".to_owned()),
        ]));
        assert_eq!(
            Vec::<String>::from_object_field(owned).expect("owned list"),
            vec!["a".to_owned(), "b".to_owned()]
        );

        let nested = ObjectField::Owned(Value::List(vec![Value::List(vec![Value::String(
            "x".to_owned(),
        )])]));
        assert_eq!(
            Vec::<Vec<String>>::from_object_field(nested).expect("nested owned list"),
            vec![vec!["x".to_owned()]]
        );

        let borrowed_val = Value::List(vec![Value::Int(1), Value::Int(2)]);
        assert_eq!(
            Vec::<i64>::from_object_field(ObjectField::Value(&borrowed_val))
                .expect("borrowed list"),
            vec![1, 2]
        );

        assert_eq!(
            Vec::<String>::from_object_field(ObjectField::Str("solo")).expect("single value"),
            vec!["solo".to_owned()]
        );

        assert!(Vec::<String>::from_object_field(ObjectField::Null).is_err());
        assert!(Vec::<String>::from_object_field(ObjectField::Owned(Value::Null)).is_err());
    }

    #[derive(Debug)]
    struct InternalLeaf;
    impl FromValue for InternalLeaf {
        fn from_value(value: &Value) -> Result<Self, Error> {
            match value.as_str() {
                Some("io") => Err(std::io::Error::other("secret io failure").into()),
                Some("io_ext") => Err(Error::from(std::io::Error::other("secret io with ext"))
                    .with_extension("traceId", Value::from("t-42"))),
                Some("public") => Err(Error::new("invalid leaf value")),
                _ => Ok(Self),
            }
        }
    }

    #[derive(Debug)]
    struct InternalRefLeaf;
    impl<'a> FromValueRef<'a> for InternalRefLeaf {
        fn from_value_ref(value: &'a Value) -> Result<Self, Error> {
            match value.as_str() {
                Some("io") => Err(std::io::Error::other("secret ref io failure").into()),
                Some("public") => Err(Error::new("invalid ref leaf")),
                _ => Ok(Self),
            }
        }
    }

    #[derive(Debug)]
    struct NestedInput;
    impl FromValue for NestedInput {
        fn from_value(value: &Value) -> Result<Self, Error> {
            let obj = input_object(value, "NestedInput")?;
            let _: InternalLeaf = input_field(obj, "NestedInput", "leaf")?;
            Ok(Self)
        }
    }

    #[test]
    fn input_helpers_preserve_internal_errors_and_extensions() {
        use std::io;

        let obj_io = OrderedMap::from_iter([("leaf".to_owned(), Value::from("io"))]);
        let err = input_field::<InternalLeaf>(&obj_io, "Outer", "leaf").unwrap_err();
        assert!(err.is_internal());
        assert_eq!(
            err.downcast_ref::<io::Error>().map(ToString::to_string),
            Some("secret io failure".to_owned())
        );

        let err_or_else =
            input_field_or_else::<InternalLeaf>(&obj_io, "Outer", "leaf", || InternalLeaf)
                .unwrap_err();
        assert!(err_or_else.is_internal());
        assert!(err_or_else.downcast_ref::<io::Error>().is_some());

        let err_ref = input_field_ref::<InternalRefLeaf>(&obj_io, "Outer", "leaf").unwrap_err();
        assert!(err_ref.is_internal());
        assert_eq!(
            err_ref.downcast_ref::<io::Error>().map(ToString::to_string),
            Some("secret ref io failure".to_owned())
        );

        let val_io = Value::Object(obj_io.clone());
        let err_obj_field = object_field::<InternalLeaf>(&val_io, "Outer", "leaf").unwrap_err();
        assert!(err_obj_field.is_internal());
        assert!(err_obj_field.downcast_ref::<io::Error>().is_some());

        // Extensions attached to an internal error survive wrapping and merge via ErrorPolicy.
        let obj_ext = OrderedMap::from_iter([("leaf".to_owned(), Value::from("io_ext"))]);
        let err_ext = input_field::<InternalLeaf>(&obj_ext, "Outer", "leaf").unwrap_err();
        assert!(err_ext.is_internal());
        let mapped = crate::error::ErrorPolicy::default().map(err_ext);
        assert_eq!(mapped.message, crate::error::INTERNAL_ERROR_MESSAGE);
        assert_eq!(
            mapped.extensions.get("code"),
            Some(&Value::from(codes::INTERNAL_SERVER_ERROR))
        );
        assert_eq!(mapped.extensions.get("traceId"), Some(&Value::from("t-42")));

        // Nested InputObject, Option<T>, and Vec<T> all preserve internal errors.
        let nested_obj = OrderedMap::from_iter([("nested".to_owned(), val_io)]);
        let err_nested = input_field::<NestedInput>(&nested_obj, "Root", "nested").unwrap_err();
        assert!(err_nested.is_internal());
        assert!(err_nested.downcast_ref::<io::Error>().is_some());

        let err_opt = input_field::<Option<InternalLeaf>>(&obj_io, "Outer", "leaf").unwrap_err();
        assert!(err_opt.is_internal());
        assert!(err_opt.downcast_ref::<io::Error>().is_some());
        let obj_null = OrderedMap::from_iter([("leaf".to_owned(), Value::Null)]);
        assert!(
            input_field::<Option<InternalLeaf>>(&obj_null, "Outer", "leaf")
                .unwrap()
                .is_none()
        );
        let obj_empty = OrderedMap::new();
        assert!(
            input_field::<Option<InternalLeaf>>(&obj_empty, "Outer", "leaf")
                .unwrap()
                .is_none()
        );

        let obj_list = OrderedMap::from_iter([(
            "items".to_owned(),
            Value::List(vec![Value::from("ok"), Value::from("io")]),
        )]);
        let err_vec = input_field::<Vec<InternalLeaf>>(&obj_list, "Outer", "items").unwrap_err();
        assert!(err_vec.is_internal());
        assert!(err_vec.downcast_ref::<io::Error>().is_some());

        // Public errors keep exact BAD_USER_INPUT formatting and InputFault metadata.
        let obj_pub = OrderedMap::from_iter([("leaf".to_owned(), Value::from("public"))]);
        let err_pub = input_field::<InternalLeaf>(&obj_pub, "Outer", "leaf").unwrap_err();
        assert!(!err_pub.is_internal());
        let fe_pub = crate::error::ErrorPolicy::default().map(err_pub);
        assert_eq!(fe_pub.message, "Outer.leaf: invalid leaf value");
        assert_eq!(
            fe_pub.extensions.get("code"),
            Some(&Value::from(codes::BAD_USER_INPUT))
        );
    }
}
