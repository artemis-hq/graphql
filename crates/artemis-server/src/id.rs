//! The GraphQL `ID` scalar newtype.

use std::borrow::Borrow;
use std::fmt;
use std::ops::Deref;

use artemis_core::{ObjectField, Value};

use crate::error::Error;
use crate::value::{AsFieldValue, FromValue, IntoValue, TakeFieldValue, mismatch, mismatch_field};

/// A GraphQL `ID` scalar value.
///
/// `Id` is a zero-overhead newtype around `String` shared across every
/// Artemis tier (runtime API, `artemis-schema-first`,
/// `artemis-codegenerator`, and `artemis-code-first`):
///
/// - In `artemis-code-first`, `Id` emits the built-in `ID` scalar (whereas
///   `String` emits `String`).
/// - In schema-first tiers (`artemis-server`, `artemis-schema-first`,
///   `artemis-codegenerator`), both `Id` and `String` are accepted for SDL
///   `ID` fields, arguments, input-object fields, and federation keys.
/// - [`FromValue`] accepts both `Value::String` and `Value::Int` (matching
///   GraphQL `ID` input coercion). [`IntoValue`], [`AsFieldValue`], and
///   [`TakeFieldValue`] move or borrow the inner `String` with zero extra
///   allocations compared with `String`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Id(pub String);

impl Id {
    /// Wrap any string-like value as a GraphQL `ID`.
    #[inline]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Borrow the underlying string slice.
    #[inline]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Consume the wrapper and return the inner `String`.
    #[inline]
    pub fn into_inner(self) -> String {
        self.0
    }
}

impl Deref for Id {
    type Target = str;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<str> for Id {
    #[inline]
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for Id {
    #[inline]
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for Id {
    #[inline]
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<&str> for Id {
    #[inline]
    fn from(s: &str) -> Self {
        Self(s.to_owned())
    }
}

impl From<&String> for Id {
    #[inline]
    fn from(s: &String) -> Self {
        Self(s.clone())
    }
}

impl From<Id> for String {
    #[inline]
    fn from(id: Id) -> Self {
        id.0
    }
}

impl From<Id> for Value {
    #[inline]
    fn from(id: Id) -> Self {
        Self::String(id.0)
    }
}

impl From<i32> for Id {
    #[inline]
    fn from(v: i32) -> Self {
        Self(v.to_string())
    }
}

impl From<i64> for Id {
    #[inline]
    fn from(v: i64) -> Self {
        Self(v.to_string())
    }
}

impl From<u32> for Id {
    #[inline]
    fn from(v: u32) -> Self {
        Self(v.to_string())
    }
}

impl From<u64> for Id {
    #[inline]
    fn from(v: u64) -> Self {
        Self(v.to_string())
    }
}

impl From<usize> for Id {
    #[inline]
    fn from(v: usize) -> Self {
        Self(v.to_string())
    }
}

impl PartialEq<str> for Id {
    #[inline]
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for Id {
    #[inline]
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

impl PartialEq<String> for Id {
    #[inline]
    fn eq(&self, other: &String) -> bool {
        self.0 == *other
    }
}

impl FromValue for Id {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::String(s) => Ok(Self(s.clone())),
            Value::Int(i) => Ok(Self(i.to_string())),
            _ => Err(mismatch("ID", value)),
        }
    }

    #[inline]
    fn from_owned_value(value: Value) -> Result<Self, Error> {
        match value {
            Value::String(s) => Ok(Self(s)),
            Value::Int(i) => Ok(Self(i.to_string())),
            other => Err(mismatch("ID", &other)),
        }
    }

    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        match field {
            ObjectField::Str(s) => Ok(Self(s.to_owned())),
            ObjectField::Int(i) => Ok(Self(i.to_string())),
            ObjectField::Owned(Value::String(s)) => Ok(Self(s)),
            ObjectField::Value(v) => Self::from_value(v),
            ObjectField::Owned(v) => Self::from_value(&v),
            other => Err(mismatch_field("ID", &other)),
        }
    }
}

impl IntoValue for Id {
    #[inline]
    fn into_value(self) -> Value {
        Value::String(self.0)
    }
}

impl AsFieldValue for Id {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Str(self.0.as_str())
    }
}

impl TakeFieldValue for Id {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        Value::String(std::mem::take(&mut self.0))
    }
}
