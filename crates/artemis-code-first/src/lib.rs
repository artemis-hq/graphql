//! Code-first GraphQL schema construction for Artemis.
//!
//! Define GraphQL objects, inputs, enums, unions, interfaces, custom scalars,
//! federation entities, subscriptions, and resolvers in Rust, then register
//! them into [`artemis_server::ServerBuilder`] — standalone or combined with
//! `.graphql` SDL files and `artemis-schema-first` in a hybrid subgraph.
//!
//! Every macro expands strictly to implementations of the shared schema
//! metadata traits in [`artemis_server::schema`] ([`GraphQLType`],
//! [`OutputType`], [`InputType`], [`ObjectType`], [`ComplexObject`],
//! [`ObjectExtension`], [`SubscriptionType`]) and
//! [`artemis_server::ServerBuilder`] calls. All six data-type derives
//! (`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`, `Interface`) are
//! re-exported directly from `artemis-schema-first`, so a type derived once
//! works in every tier. Built-in scalar conversions (including [`Id`],
//! re-exported from `artemis-server`) follow
//! [`artemis_server`'s built-in scalar mapping](artemis_server#built-in-scalar-mapping).

mod schema;
mod types;

pub use artemis_server::schema::{
    ComplexObject, DirectiveMeta, EnumMeta, EnumValueMeta, FederationVersion, FieldMeta,
    GraphQLType, InputObjectMeta, InputType, InputValueMeta, InterfaceMeta, ObjectExtension,
    ObjectExtensionMeta, ObjectMeta, ObjectType, OutputType, ResolverOutput, ScalarMeta,
    StreamItemOutput, SubscriptionType, TypeRef, TypeRegistry, UnionMeta, ast_string,
    input_type_ref, output_type_ref, parse_const_value, register_input, register_output,
    register_resolver_output, resolver_output_type_ref, value_to_ast,
};
pub use artemis_server::{
    ContextData, CustomScalar, FromCtx, FromEntityCtx, FromRepresentation, FromRequestCtx, Id,
    JsonCoercer, LocalContext, LocalContextUpdate, RepresentationExt, RequestCtx, ScalarCoercer,
    WithLocal, impl_from_request_ctx,
};
pub use schema::{Schema, SchemaBuilder};
pub use types::{External, ExternalType};

/// Code-first `#[object]` attribute macro, the six unified schema-metadata
/// derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`,
/// `Interface`), and the `Representation` derive (re-exported from
/// `artemis-schema-first`). Enabled by the default `macros` feature.
#[cfg(feature = "macros")]
pub use artemis_code_first_macros::object;
#[cfg(feature = "macros")]
pub use artemis_schema_first::{
    Enum, InputObject, Interface, Representation, Scalar, SimpleObject, Union,
};

/// Re-exports used by macro expansions so callers do not need extra imports.
#[doc(hidden)]
pub mod __private {
    pub use artemis_parser;
    pub use artemis_server;
}
