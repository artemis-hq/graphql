//! [`ExternalType`], [`External`], and [`define_external_type!`] for
//! referencing SDL-defined GraphQL types as raw [`Value`]s from code-first
//! resolvers when no Rust domain struct is shared.

use std::borrow::Cow;
use std::marker::PhantomData;

use artemis_server::schema::{GraphQLType, InputType, OutputType, TypeRegistry};
use artemis_server::{
    AsFieldValue, Error, FromValue, IntoValue, ObjectField, TakeFieldValue, Value,
};

/// Marker trait for a GraphQL type defined outside code-first (for example in
/// a `.graphql` SDL file in a hybrid subgraph).
///
/// Pair with [`External`] (or the [`crate::define_external_type!`] macro) to
/// reference an SDL-defined type from code-first arguments or return types
/// without emitting a duplicate type definition. When the SDL-defined type
/// already has a Rust struct deriving `SimpleObject` / `InputObject` / `Enum` /
/// `Scalar`, prefer using that struct directly together with
/// [`crate::SchemaBuilder::external_type`].
pub trait ExternalType {
    /// The exact GraphQL type name defined in the external SDL.
    const NAME: &'static str;
}

/// A wrapper around [`Value`] typed as an SDL-defined [`ExternalType`].
///
/// [`GraphQLType::register`] is a no-op because the type is defined in SDL.
#[derive(Debug, Clone, PartialEq)]
pub struct External<T: ExternalType>(pub Value, PhantomData<fn() -> T>);

impl<T: ExternalType> External<T> {
    /// Wrap a [`Value`] as an external GraphQL type `T`.
    #[inline]
    pub const fn new(value: Value) -> Self {
        Self(value, PhantomData)
    }

    /// Borrow the underlying [`Value`].
    #[inline]
    pub const fn as_value(&self) -> &Value {
        &self.0
    }

    /// Consume the wrapper and return the inner [`Value`].
    #[inline]
    pub fn into_inner(self) -> Value {
        self.0
    }
}

impl<T: ExternalType> From<Value> for External<T> {
    #[inline]
    fn from(value: Value) -> Self {
        Self::new(value)
    }
}

impl<T: ExternalType> FromValue for External<T> {
    #[inline]
    fn from_value(value: &Value) -> Result<Self, Error> {
        Ok(Self::new(value.clone()))
    }

    #[inline]
    fn from_object_field(field: ObjectField<'_>) -> Result<Self, Error> {
        Ok(Self::new(field.into_value()))
    }
}

impl<T: ExternalType> IntoValue for External<T> {
    #[inline]
    fn into_value(self) -> Value {
        self.0
    }
}

impl<T: ExternalType> AsFieldValue for External<T> {
    #[inline]
    fn as_field_value(&self) -> ObjectField<'_> {
        ObjectField::Value(&self.0)
    }
}

impl<T: ExternalType> TakeFieldValue for External<T> {
    #[inline]
    fn take_field_value(&mut self) -> Value {
        std::mem::replace(&mut self.0, Value::Null)
    }
}

impl<T: ExternalType> GraphQLType for External<T> {
    const SDL_TYPE_NAME: Option<&'static str> = Some(T::NAME);

    fn type_name() -> Cow<'static, str> {
        Cow::Borrowed(T::NAME)
    }

    fn register(_registry: &mut TypeRegistry) {}

    #[inline]
    fn __ast_type() -> artemis_parser::Type {
        artemis_server::schema::ast_non_null_named_type(T::NAME)
    }

    #[inline]
    fn __ast_nullable_type() -> artemis_parser::Type {
        artemis_server::schema::ast_named_type(T::NAME)
    }
}

impl<T: ExternalType> OutputType for External<T> {}

impl<T: ExternalType> InputType for External<T> {}

/// Declare a marker type for referencing an SDL-defined GraphQL type from
/// code-first resolvers in a hybrid subgraph.
///
/// ```
/// use artemis_code_first::{External, define_external_type};
///
/// define_external_type!(pub LegacyUser);
/// define_external_type!(pub LegacyOrder = "Order");
///
/// fn _example(_: External<LegacyUser>, _: External<LegacyOrder>) {}
/// ```
#[macro_export]
macro_rules! define_external_type {
    ($vis:vis $ident:ident) => {
        $crate::define_external_type!($vis $ident = stringify!($ident));
    };
    ($vis:vis $ident:ident = $name:expr) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        $vis struct $ident;

        impl $crate::ExternalType for $ident {
            const NAME: &'static str = $name;
        }
    };
}
