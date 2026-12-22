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

#[doc(hidden)]
pub use artemis_server::schema::{
    __input_ast_type, __output_ast_type, __resolver_output_ast_type, ast_bool, ast_desc_enum_value,
    ast_desc_field, ast_dir_deprecated, ast_dir_flag, ast_dir_key, ast_dir_override, ast_dir_raw,
    ast_dir_str, ast_enum_value, ast_field, ast_field_plain, ast_float, ast_input_value,
    ast_input_value_default, ast_int, ast_name_node, ast_named_type, ast_non_null_list_type,
    ast_non_null_named_type, ast_simple_enum_value, ast_simple_field, ast_simple_input_value,
    ast_str,
};
pub use artemis_server::schema::{
    ComplexObject, DirectiveMeta, EnumMeta, EnumValueMeta, FederationVersion, FieldMeta,
    GraphQLType, InputObjectMeta, InputType, InputValueMeta, InterfaceMeta, ObjectExtension,
    ObjectExtensionMeta, ObjectMeta, ObjectType, OutputType, ResolverOutput, ScalarMeta,
    StreamItemOutput, SubscriptionType, TypeRef, TypeRegistry, UnionMeta, ast_string,
    input_type_ref, output_type_ref, parse_const_value, register_input, register_output,
    register_resolver_output, resolver_output_type_ref, value_to_ast,
};
pub use artemis_server::{
    ContextData, CustomScalar, FromCtx, FromEntityCtx, Id, JsonCoercer, LocalContext,
    LocalContextUpdate, ScalarCoercer, WithLocal,
};
pub use schema::{Schema, SchemaBuilder};
pub use types::{External, ExternalType};

/// Code-first `#[object]` attribute macro and the six unified data-type
/// derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`,
/// `Interface`, re-exported from `artemis-schema-first`). Enabled by the
/// default `macros` feature.
#[cfg(feature = "macros")]
pub use artemis_code_first_macros::object;
#[cfg(feature = "macros")]
pub use artemis_schema_first::{Enum, InputObject, Interface, Scalar, SimpleObject, Union};

/// Re-exports used by macro expansions so callers do not need extra imports.
#[doc(hidden)]
pub mod __private {
    pub use artemis_parser;
    pub use artemis_server;
}
