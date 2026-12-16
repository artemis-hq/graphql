//! GraphQL schema metadata and type registration traits shared across all
//! Artemis tiers (`artemis-server`, `artemis-schema-first`,
//! `artemis-code-first`, and `artemis-codegenerator`).
//!
//! Types that derive `SimpleObject`, `InputObject`, `Enum`, or `Scalar`
//! implement [`GraphQLType`] (plus [`OutputType`] / [`InputType`]) against the
//! traits in this module so a single domain struct can be returned from
//! schema-first resolvers, bound via `artemis-codegenerator`'s
//! `Config::map_type`, and registered in an `artemis-code-first` schema —
//! without requiring schema-first crates to depend on `artemis-code-first`.

mod ast_util;
mod registry;
mod types;

pub use ast_util::{
    AstDirective, DirectiveMeta, FederationVersion, TypeRef, ast_bool, ast_float, ast_int, ast_str,
    ast_string, parse_const_value, value_to_ast,
};
pub use registry::{
    BuilderStep, EnumMeta, EnumValueMeta, FieldMeta, InputObjectMeta, InputValueMeta,
    InterfaceMeta, ObjectExtensionMeta, ObjectMeta, ScalarMeta, TypeRegistry, UnionMeta,
    ast_enum_value, ast_field, ast_input_value, ast_simple_enum_value, ast_simple_field,
    ast_simple_input,
};
pub use types::{
    ComplexObject, GraphQLType, InputType, ObjectExtension, ObjectType, OutputType, ResolverOutput,
    StreamItemOutput, SubscriptionType, input_type_ref, output_type_ref, reg_input, reg_output,
    reg_resolver_output, reg_stream_item, register_input, register_output,
    register_resolver_output, resolver_output_type_ref,
};
