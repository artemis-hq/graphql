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
    DirectiveMeta, FederationVersion, TypeRef, ast_string, parse_const_value, value_to_ast,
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
    ComplexObject, GraphQLType, InputType, ObjectExtension, ObjectType, OutputType, ResolverOutput,
    StreamItemOutput, SubscriptionType, input_type_ref, output_type_ref, register_input,
    register_output, register_resolver_output, resolver_output_type_ref,
};
