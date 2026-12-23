//! GraphQL schema metadata and type registration traits shared across all
//! Artemis tiers (`artemis-server`, `artemis-schema-first`,
//! `artemis-code-first`, and `artemis-codegenerator`).
//!
//! Types that derive `SimpleObject`, `InputObject`, `Enum`, `Scalar`, `Union`,
//! or `Interface` implement [`GraphQLType`] (plus [`OutputType`] /
//! [`InputType`]) against the traits in this module so a single domain type can
//! be returned from schema-first resolvers, bound via `artemis-codegenerator`'s
//! `Config::map_type`, and registered in an `artemis-code-first` schema —
//! without requiring schema-first crates to depend on `artemis-code-first`.

mod ast_util;
mod registry;
mod sdl_check;
mod types;

pub use ast_util::{
    DirectiveMeta, FederationVersion, TypeRef, ast_bool, ast_desc_enum_value, ast_desc_field,
    ast_dir_deprecated, ast_dir_flag, ast_dir_key, ast_dir_override, ast_dir_raw, ast_dir_str,
    ast_enum_value, ast_field, ast_field_plain, ast_float, ast_input_value,
    ast_input_value_default, ast_int, ast_name_node, ast_named_type, ast_non_null_list_type,
    ast_non_null_named_type, ast_simple_enum_value, ast_simple_field, ast_simple_input_value,
    ast_str, ast_string, parse_const_value, value_to_ast,
};
pub use registry::{
    BuilderStep, EnumMeta, EnumValueMeta, FieldMeta, InputObjectMeta, InputValueMeta,
    InterfaceMeta, ObjectExtensionMeta, ObjectMeta, ScalarMeta, TypeRegistry, UnionMeta,
};
pub use sdl_check::{
    SdlInput, SdlOutput, SdlStreamOutput, SdlTypeKind, assert_sdl_input,
    assert_sdl_interface_member, assert_sdl_output, assert_sdl_stream_output,
    assert_sdl_union_member,
};
pub use types::{
    __input_ast_type, __output_ast_type, __resolver_output_ast_type, ComplexObject, GraphQLType,
    InputType, ObjectExtension, ObjectType, OutputType, ResolverOutput, StreamItemOutput,
    SubscriptionType, input_type_ref, output_type_ref, register_input, register_output,
    register_resolver_output, resolver_output_type_ref,
};
