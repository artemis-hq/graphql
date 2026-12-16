//! Core GraphQL schema-metadata traits ([`GraphQLType`], [`OutputType`],
//! [`InputType`], [`ResolverOutput`], [`ObjectType`], [`ComplexObject`],
//! [`ObjectExtension`], [`SubscriptionType`], [`StreamItemOutput`]) and
//! implementations for Rust primitives and standard containers.

use std::borrow::Cow;
use std::sync::Arc;

use crate::{FromValue, Id, IntoResolvedValue, IntoValue, TypedObject, WithLocal};

use super::ast_util::TypeRef;
use super::registry::TypeRegistry;

/// A Rust type that corresponds to a GraphQL type reference.
///
/// Built-in scalars (`String`, `bool`, integers, floats, [`Id`]) and container
/// wrappers (`Option<T>`, `Vec<T>`, `Box<T>`, `Arc<T>`, `&str`) implement this
/// trait out of the box. User-defined types implement it manually or through
/// the unified `SimpleObject`, `InputObject`, `Enum`, `Scalar` derives and
/// `artemis-code-first`'s `Union`, `Interface`, and `#[object]` macros.
pub trait GraphQLType {
    /// The named GraphQL type (for example `"String"`, `"ID"`, `"Product"`).
    fn type_name() -> Cow<'static, str>;

    /// The full GraphQL type reference, including list and non-null wrappers.
    ///
    /// Defaults to non-null `Self::type_name()` (e.g. `Product!`). `Option<T>`
    /// unwraps the outer `!` and `Vec<T>` wraps `[T]!`.
    fn type_ref() -> TypeRef {
        TypeRef::non_null(TypeRef::named(Self::type_name()))
    }

    /// Register this type's GraphQL definition (and any transitively
    /// referenced types, resolvers, scalars, or entities) into `registry`.
    fn register(registry: &mut TypeRegistry);
}

/// A GraphQL type that may appear in output positions (object field return
/// types, subscription event types, union/interface members).
pub trait OutputType: GraphQLType + IntoValue {}

/// A Rust return type that may be returned from a field, subscription, or
/// `@stream` resolver.
///
/// Every [`OutputType`] is a [`ResolverOutput`], as is [`WithLocal<T>`] and
/// common `Option` / `Vec` combinations containing [`WithLocal<T>`] so
/// resolvers can attach subtree-scoped [`crate::LocalContext`] without leaking
/// [`WithLocal`] into the generated GraphQL schema.
pub trait ResolverOutput: GraphQLType + IntoResolvedValue {}

impl<T: OutputType> ResolverOutput for T {}

/// A GraphQL type that may appear in input positions (field arguments, input
/// object fields).
pub trait InputType: GraphQLType + FromValue {}

/// Register an [`OutputType`] into `registry` (statically checking the
/// `OutputType` bound).
#[inline]
pub fn register_output<T: OutputType>(registry: &mut TypeRegistry) {
    T::register(registry);
}

/// Return the [`TypeRef`] of an [`OutputType`] (statically checking the
/// `OutputType` bound).
#[inline]
pub fn output_type_ref<T: OutputType>() -> TypeRef {
    T::type_ref()
}

/// Register a [`ResolverOutput`] into `registry` (statically checking the
/// `ResolverOutput` bound).
#[inline]
pub fn register_resolver_output<T: ResolverOutput>(registry: &mut TypeRegistry) {
    T::register(registry);
}

/// Return the [`TypeRef`] of a [`ResolverOutput`] (statically checking the
/// `ResolverOutput` bound).
#[inline]
pub fn resolver_output_type_ref<T: ResolverOutput>() -> TypeRef {
    T::type_ref()
}

/// Register an [`InputType`] into `registry` (statically checking the
/// `InputType` bound).
#[inline]
pub fn register_input<T: InputType>(registry: &mut TypeRegistry) {
    T::register(registry);
}

/// Return the [`TypeRef`] of an [`InputType`] (statically checking the
/// `InputType` bound).
#[inline]
pub fn input_type_ref<T: InputType>() -> TypeRef {
    T::type_ref()
}

/// Register an [`OutputType`] and return its [`TypeRef`] in one call.
#[doc(hidden)]
#[inline]
pub fn reg_output<T: OutputType>(registry: &mut TypeRegistry) -> TypeRef {
    T::register(registry);
    T::type_ref()
}

/// Register a [`ResolverOutput`] and return its [`TypeRef`] in one call.
#[doc(hidden)]
#[inline]
pub fn reg_resolver_output<T: ResolverOutput>(registry: &mut TypeRegistry) -> TypeRef {
    T::register(registry);
    T::type_ref()
}

/// Register an [`InputType`] and return its [`TypeRef`] in one call.
#[doc(hidden)]
#[inline]
pub fn reg_input<T: InputType>(registry: &mut TypeRegistry) -> TypeRef {
    T::register(registry);
    T::type_ref()
}

/// Register a [`StreamItemOutput`] and return its item [`TypeRef`] in one call.
#[doc(hidden)]
#[inline]
pub fn reg_stream_item<T: StreamItemOutput>(registry: &mut TypeRegistry) -> TypeRef {
    T::register_item(registry);
    T::item_type_ref()
}

/// A GraphQL object type whose fields (and optional federation entity
/// resolvers) are registered via an instance of `Self` (for example `Query`,
/// `Mutation`, or any `#[object] impl MyType`).
pub trait ObjectType: GraphQLType {
    /// Register this object's type definition and its field/entity resolvers
    /// into `registry`.
    fn register_resolvers(self, registry: &mut TypeRegistry);
}

/// Additional computed fields and/or federation entity resolvers attached to a
/// `#[derive(SimpleObject)]` type via `#[object(complex)]`.
pub trait ComplexObject: GraphQLType {
    /// Append computed field definitions and register their resolvers/entities
    /// onto `Self::type_name()` in `registry`.
    fn register_complex(registry: &mut TypeRegistry);
}

/// A GraphQL object augmentation/extension registered via `#[object(extends)]`.
///
/// Useful in hybrid subgraphs to extend an object type defined in a
/// `.graphql` SDL file (such as `extend type Query` or `extend type Product`)
/// or to attach computed fields and entity resolvers to a `#[derive(SimpleObject)]`
/// struct defined in another crate.
pub trait ObjectExtension {
    /// The GraphQL object type being extended (for example `"Query"`).
    fn target_type_name() -> Cow<'static, str>;

    /// Emit the extension/augmentation and register its field/entity resolvers
    /// into `registry`.
    fn register_extension(self, registry: &mut TypeRegistry);
}

/// A GraphQL `Subscription` root object type registered via
/// `#[object(subscription)]`.
pub trait SubscriptionType: GraphQLType {
    /// Register the subscription root object definition and subscribe
    /// resolvers into `registry`.
    fn register_subscription(self, registry: &mut TypeRegistry);
}

/// Helper trait for extracting the GraphQL output type from a `Stream::Item`
/// (either an infallible `T: ResolverOutput` or a fallible `Result<T, E>`).
pub trait StreamItemOutput {
    /// The GraphQL type reference of one yielded item.
    fn item_type_ref() -> TypeRef;

    /// Register the yielded item's GraphQL type into `registry`.
    fn register_item(registry: &mut TypeRegistry);
}

impl<T: ResolverOutput> StreamItemOutput for T {
    fn item_type_ref() -> TypeRef {
        T::type_ref()
    }

    fn register_item(registry: &mut TypeRegistry) {
        T::register(registry);
    }
}

impl<T: ResolverOutput, E> StreamItemOutput for Result<T, E> {
    fn item_type_ref() -> TypeRef {
        T::type_ref()
    }

    fn register_item(registry: &mut TypeRegistry) {
        T::register(registry);
    }
}

// ---------------------------------------------------------------------------
// Built-in GraphQL scalars
// ---------------------------------------------------------------------------

macro_rules! impl_builtin_scalar {
    ($ty:ty => $gql:literal) => {
        impl GraphQLType for $ty {
            fn type_name() -> Cow<'static, str> {
                Cow::Borrowed($gql)
            }

            fn register(_registry: &mut TypeRegistry) {}
        }

        impl OutputType for $ty {}
        impl InputType for $ty {}
    };
}

impl_builtin_scalar!(bool => "Boolean");
impl_builtin_scalar!(i32 => "Int");
impl_builtin_scalar!(i64 => "Int");
impl_builtin_scalar!(u32 => "Int");
impl_builtin_scalar!(u64 => "Int");
impl_builtin_scalar!(usize => "Int");
impl_builtin_scalar!(f64 => "Float");
impl_builtin_scalar!(String => "String");
impl_builtin_scalar!(Id => "ID");

impl GraphQLType for &str {
    fn type_name() -> Cow<'static, str> {
        Cow::Borrowed("String")
    }

    fn register(_registry: &mut TypeRegistry) {}
}

impl OutputType for &str {}

// ---------------------------------------------------------------------------
// Built-in wrappers: Option, Vec, Box, Arc, WithLocal
// ---------------------------------------------------------------------------

impl<T: GraphQLType> GraphQLType for Option<T> {
    fn type_name() -> Cow<'static, str> {
        T::type_name()
    }

    fn type_ref() -> TypeRef {
        T::type_ref().nullable()
    }

    fn register(registry: &mut TypeRegistry) {
        T::register(registry);
    }
}

impl<T: OutputType> OutputType for Option<T> {}
impl<T: InputType> InputType for Option<T> {}

impl<T: GraphQLType> GraphQLType for Vec<T> {
    fn type_name() -> Cow<'static, str> {
        T::type_name()
    }

    fn type_ref() -> TypeRef {
        TypeRef::non_null(TypeRef::list(T::type_ref()))
    }

    fn register(registry: &mut TypeRegistry) {
        T::register(registry);
    }
}

impl<T: OutputType> OutputType for Vec<T> {}
impl<T: InputType> InputType for Vec<T> {}

impl<T: GraphQLType> GraphQLType for Box<T> {
    fn type_name() -> Cow<'static, str> {
        T::type_name()
    }

    fn type_ref() -> TypeRef {
        T::type_ref()
    }

    fn register(registry: &mut TypeRegistry) {
        T::register(registry);
    }
}

impl<T: OutputType> OutputType for Box<T> where Box<T>: IntoValue {}
impl<T: InputType> InputType for Box<T> where Box<T>: FromValue {}

impl<T: GraphQLType> GraphQLType for Arc<T> {
    fn type_name() -> Cow<'static, str> {
        T::type_name()
    }

    fn type_ref() -> TypeRef {
        T::type_ref()
    }

    fn register(registry: &mut TypeRegistry) {
        T::register(registry);
    }
}

impl<T: OutputType + TypedObject + 'static> OutputType for Arc<T> {}

impl<T: GraphQLType> GraphQLType for WithLocal<T> {
    fn type_name() -> Cow<'static, str> {
        T::type_name()
    }

    fn type_ref() -> TypeRef {
        T::type_ref()
    }

    fn register(registry: &mut TypeRegistry) {
        T::register(registry);
    }
}

impl<T: ResolverOutput> ResolverOutput for WithLocal<T> {}
impl<T: ResolverOutput> ResolverOutput for Option<WithLocal<T>> {}
impl<T: ResolverOutput> ResolverOutput for Vec<WithLocal<T>> {}
impl<T: ResolverOutput> ResolverOutput for Option<Vec<WithLocal<T>>> {}
impl<T: ResolverOutput> ResolverOutput for Vec<Option<WithLocal<T>>> {}
impl<T: ResolverOutput> ResolverOutput for Option<Vec<Option<WithLocal<T>>>> {}
impl<T: ResolverOutput> ResolverOutput for Vec<Vec<WithLocal<T>>> {}
impl<T: ResolverOutput> ResolverOutput for Option<Vec<Vec<WithLocal<T>>>> {}
