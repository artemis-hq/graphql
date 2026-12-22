//! Core GraphQL schema-metadata traits ([`GraphQLType`], [`OutputType`],
//! [`InputType`], [`ResolverOutput`], [`ObjectType`], [`ComplexObject`],
//! [`ObjectExtension`], [`SubscriptionType`], [`StreamItemOutput`]) and
//! implementations for Rust primitives and standard containers.

use std::borrow::Cow;
use std::sync::Arc;

use artemis_parser as ast;

use crate::{FromValue, Id, IntoResolvedValue, IntoValue, TypedObject, WithLocal};

use super::ast_util::{TypeRef, ast_named_type, ast_non_null_list_type, ast_non_null_named_type};
use super::registry::TypeRegistry;

/// A Rust type that corresponds to a GraphQL type reference.
///
/// Built-in scalars (`String`, `bool`, integers, floats, [`Id`]) and container
/// wrappers (`Option<T>`, `Vec<T>`, `Box<T>`, `Arc<T>`, `&str`, `Cow<'_, str>`)
/// implement this trait out of the box. User-defined types implement it
/// manually or through the unified `SimpleObject`, `InputObject`, `Enum`,
/// `Scalar`, `Union`, and `Interface` derives and `artemis-code-first`'s
/// `#[object]` macro.
pub trait GraphQLType {
    /// Compile-time GraphQL named type (for example `Some("Product")`,
    /// `Some("Decimal")`, or `Some("String")`), used by
    /// `artemis-schema-first`'s compile-time SDL type checking.
    ///
    /// Automatically populated by built-in scalars, container wrappers, and
    /// all Artemis derive/attribute macros. Manual implementations that set
    /// this to `Some("MyScalar")` participate in compile-time SDL name
    /// checking; leaving the default `None` skips name checking while still
    /// enforcing [`OutputType`] / [`InputType`] direction.
    const SDL_TYPE_NAME: Option<&'static str> = None;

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

    /// Marker set by Artemis derives for plain non-null named types so the
    /// default [`Self::__ast_type`] and [`Self::__ast_nullable_type`] construct
    /// AST nodes directly from [`Self::SDL_TYPE_NAME`] without emitting extra
    /// methods per derived type.
    #[doc(hidden)]
    const __IS_NAMED_NON_NULL: bool = false;

    /// Build the [`artemis_parser::Type`] AST directly without allocating an
    /// intermediate [`TypeRef`].
    #[doc(hidden)]
    #[inline]
    fn __ast_type() -> ast::Type {
        if Self::__IS_NAMED_NON_NULL
            && let Some(name) = Self::SDL_TYPE_NAME
        {
            return ast_non_null_named_type(name);
        }
        Self::type_ref().into_ast()
    }

    /// Build the nullable [`artemis_parser::Type`] AST (used by `Option<T>` to
    /// avoid allocating and immediately unboxing a `NonNull` wrapper).
    #[doc(hidden)]
    #[inline]
    fn __ast_nullable_type() -> ast::Type {
        if Self::__IS_NAMED_NON_NULL
            && let Some(name) = Self::SDL_TYPE_NAME
        {
            return ast_named_type(name);
        }
        match Self::__ast_type() {
            ast::Type::NonNullNamed { name, .. } => ast::Type::Named(name),
            ast::Type::NonNullList { inner, span } => ast::Type::List { inner, span },
            other @ (ast::Type::Named(_) | ast::Type::List { .. }) => other,
        }
    }
}

/// A GraphQL type that may appear in output positions (object field return
/// types, subscription event types, union/interface members).
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be used as a GraphQL output type",
    label = "expected a GraphQL output type implementing `OutputType`",
    note = "derive `SimpleObject`, `Enum`, `Scalar`, `Union`, or `Interface`, implement `GraphQLType + OutputType`, or opt out with `#[graphql(unchecked)]`"
)]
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
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be used as a GraphQL input type",
    label = "expected a GraphQL input type implementing `InputType`",
    note = "derive `InputObject`, `Enum`, or `Scalar`, implement `GraphQLType + InputType`, or opt out with `#[graphql(unchecked)]`"
)]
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

/// Return the [`artemis_parser::Type`] AST of an [`OutputType`] directly.
#[doc(hidden)]
#[inline]
pub fn __output_ast_type<T: OutputType>() -> ast::Type {
    T::__ast_type()
}

/// Return the [`artemis_parser::Type`] AST of a [`ResolverOutput`] directly.
#[doc(hidden)]
#[inline]
pub fn __resolver_output_ast_type<T: ResolverOutput>() -> ast::Type {
    T::__ast_type()
}

/// Return the [`artemis_parser::Type`] AST of an [`InputType`] directly.
#[doc(hidden)]
#[inline]
pub fn __input_ast_type<T: InputType>() -> ast::Type {
    T::__ast_type()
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

    /// Direct AST type of one yielded item (no intermediate [`TypeRef`]).
    #[doc(hidden)]
    fn __item_ast_type() -> ast::Type {
        Self::item_type_ref().into_ast()
    }
}

impl<T: ResolverOutput> StreamItemOutput for T {
    fn item_type_ref() -> TypeRef {
        T::type_ref()
    }

    fn register_item(registry: &mut TypeRegistry) {
        T::register(registry);
    }

    #[inline]
    fn __item_ast_type() -> ast::Type {
        T::__ast_type()
    }
}

impl<T: ResolverOutput, E> StreamItemOutput for Result<T, E> {
    fn item_type_ref() -> TypeRef {
        T::type_ref()
    }

    fn register_item(registry: &mut TypeRegistry) {
        T::register(registry);
    }

    #[inline]
    fn __item_ast_type() -> ast::Type {
        T::__ast_type()
    }
}

// ---------------------------------------------------------------------------
// Built-in GraphQL scalars
// ---------------------------------------------------------------------------

macro_rules! impl_builtin_scalar {
    ($ty:ty => $gql:literal) => {
        impl GraphQLType for $ty {
            const SDL_TYPE_NAME: Option<&'static str> = Some($gql);

            fn type_name() -> Cow<'static, str> {
                Cow::Borrowed($gql)
            }

            fn register(_registry: &mut TypeRegistry) {}

            #[inline]
            fn __ast_type() -> ast::Type {
                ast_non_null_named_type($gql)
            }

            #[inline]
            fn __ast_nullable_type() -> ast::Type {
                ast_named_type($gql)
            }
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
    const SDL_TYPE_NAME: Option<&'static str> = Some("String");

    fn type_name() -> Cow<'static, str> {
        Cow::Borrowed("String")
    }

    fn register(_registry: &mut TypeRegistry) {}

    #[inline]
    fn __ast_type() -> ast::Type {
        ast_non_null_named_type("String")
    }

    #[inline]
    fn __ast_nullable_type() -> ast::Type {
        ast_named_type("String")
    }
}

impl OutputType for &str {}

impl GraphQLType for Cow<'_, str> {
    const SDL_TYPE_NAME: Option<&'static str> = Some("String");

    fn type_name() -> Cow<'static, str> {
        Cow::Borrowed("String")
    }

    fn register(_registry: &mut TypeRegistry) {}

    #[inline]
    fn __ast_type() -> ast::Type {
        ast_non_null_named_type("String")
    }

    #[inline]
    fn __ast_nullable_type() -> ast::Type {
        ast_named_type("String")
    }
}

impl OutputType for Cow<'_, str> {}

// ---------------------------------------------------------------------------
// Built-in wrappers: Option, Vec, Box, Arc, WithLocal
// ---------------------------------------------------------------------------

impl<T: GraphQLType> GraphQLType for Option<T> {
    const SDL_TYPE_NAME: Option<&'static str> = T::SDL_TYPE_NAME;

    fn type_name() -> Cow<'static, str> {
        T::type_name()
    }

    fn type_ref() -> TypeRef {
        T::type_ref().nullable()
    }

    fn register(registry: &mut TypeRegistry) {
        T::register(registry);
    }

    #[inline]
    fn __ast_type() -> ast::Type {
        T::__ast_nullable_type()
    }

    #[inline]
    fn __ast_nullable_type() -> ast::Type {
        T::__ast_nullable_type()
    }
}

impl<T: OutputType> OutputType for Option<T> {}
impl<T: InputType> InputType for Option<T> {}

impl<T: GraphQLType> GraphQLType for Vec<T> {
    const SDL_TYPE_NAME: Option<&'static str> = T::SDL_TYPE_NAME;

    fn type_name() -> Cow<'static, str> {
        T::type_name()
    }

    fn type_ref() -> TypeRef {
        TypeRef::non_null(TypeRef::list(T::type_ref()))
    }

    fn register(registry: &mut TypeRegistry) {
        T::register(registry);
    }

    #[inline]
    fn __ast_type() -> ast::Type {
        ast_non_null_list_type(T::__ast_type())
    }

    #[inline]
    fn __ast_nullable_type() -> ast::Type {
        ast::Type::List {
            inner: Box::new(T::__ast_type()),
            span: ast::Span::default(),
        }
    }
}

impl<T: OutputType> OutputType for Vec<T> {}
impl<T: InputType> InputType for Vec<T> {}

impl<T: GraphQLType> GraphQLType for Box<T> {
    const SDL_TYPE_NAME: Option<&'static str> = T::SDL_TYPE_NAME;

    fn type_name() -> Cow<'static, str> {
        T::type_name()
    }

    fn type_ref() -> TypeRef {
        T::type_ref()
    }

    fn register(registry: &mut TypeRegistry) {
        T::register(registry);
    }

    #[inline]
    fn __ast_type() -> ast::Type {
        T::__ast_type()
    }

    #[inline]
    fn __ast_nullable_type() -> ast::Type {
        T::__ast_nullable_type()
    }
}

impl<T: OutputType> OutputType for Box<T> where Box<T>: IntoValue {}
impl<T: InputType> InputType for Box<T> where Box<T>: FromValue {}

impl<T: GraphQLType> GraphQLType for Arc<T> {
    const SDL_TYPE_NAME: Option<&'static str> = T::SDL_TYPE_NAME;

    fn type_name() -> Cow<'static, str> {
        T::type_name()
    }

    fn type_ref() -> TypeRef {
        T::type_ref()
    }

    fn register(registry: &mut TypeRegistry) {
        T::register(registry);
    }

    #[inline]
    fn __ast_type() -> ast::Type {
        T::__ast_type()
    }

    #[inline]
    fn __ast_nullable_type() -> ast::Type {
        T::__ast_nullable_type()
    }
}

impl<T: OutputType + TypedObject + 'static> OutputType for Arc<T> {}

impl<T: GraphQLType> GraphQLType for WithLocal<T> {
    const SDL_TYPE_NAME: Option<&'static str> = T::SDL_TYPE_NAME;

    fn type_name() -> Cow<'static, str> {
        T::type_name()
    }

    fn type_ref() -> TypeRef {
        T::type_ref()
    }

    fn register(registry: &mut TypeRegistry) {
        T::register(registry);
    }

    #[inline]
    fn __ast_type() -> ast::Type {
        T::__ast_type()
    }

    #[inline]
    fn __ast_nullable_type() -> ast::Type {
        T::__ast_nullable_type()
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
