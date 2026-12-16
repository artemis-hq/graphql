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
//! [`artemis_server::ServerBuilder`] calls. The four data-type derives
//! (`SimpleObject`, `InputObject`, `Enum`, `Scalar`) are re-exported directly
//! from `artemis-schema-first`, so a type derived once works in every tier.
//! Built-in scalar conversions (including [`Id`], re-exported from
//! `artemis-server`) follow
//! [`artemis_server`'s built-in scalar mapping](artemis_server#built-in-scalar-mapping).

mod schema;
mod types;

pub use artemis_server::schema::{
    AstDirective, ComplexObject, DirectiveMeta, EnumMeta, EnumValueMeta, FederationVersion,
    FieldMeta, GraphQLType, InputObjectMeta, InputType, InputValueMeta, InterfaceMeta,
    ObjectExtension, ObjectExtensionMeta, ObjectMeta, ObjectType, OutputType, ResolverOutput,
    ScalarMeta, StreamItemOutput, SubscriptionType, TypeRef, TypeRegistry, UnionMeta, ast_bool,
    ast_enum_value, ast_field, ast_float, ast_input_value, ast_int, ast_simple_enum_value,
    ast_simple_field, ast_simple_input, ast_str, ast_string, input_type_ref, output_type_ref,
    parse_const_value, reg_input, reg_output, reg_resolver_output, reg_stream_item, register_input,
    register_output, register_resolver_output, resolver_output_type_ref, value_to_ast,
};
pub use artemis_server::{Id, LocalContext, LocalContextUpdate, WithLocal};
pub use schema::{Schema, SchemaBuilder};
pub use types::{External, ExternalType};

/// Code-first proc macros (`#[object]`, `Union`, `Interface`) and the unified
/// data-type derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`,
/// re-exported from `artemis-schema-first`). Enabled by the default `macros`
/// feature.
#[cfg(feature = "macros")]
pub use artemis_code_first_macros::{Interface, Union, object};
#[cfg(feature = "macros")]
pub use artemis_schema_first::{Enum, InputObject, Scalar, SimpleObject};

/// Re-exports used by macro expansions so callers do not need extra imports.
#[doc(hidden)]
pub mod __private {
    pub use artemis_parser;
    pub use artemis_server;
}
