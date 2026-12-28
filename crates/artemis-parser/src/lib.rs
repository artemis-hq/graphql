//! Dependency-free GraphQL lexer, recursive-descent parser, AST, and printer.
//!
//! `artemis-parser` implements the current GraphQL specification draft for both
//! executable documents (queries, mutations, subscriptions, fragments) and type
//! system documents (SDL definitions and extensions, including descriptions,
//! `repeatable` directives, `@oneOf`, variable directives, and schema extensions).
//!
//! # Example
//!
//! ```
//! use artemis_parser::{parse, print_document};
//!
//! let source = r#"
//!     query GetUser($id: ID!) {
//!         user(id: $id) {
//!             id
//!             name
//!         }
//!     }
//! "#;
//!
//! let doc = parse(source).into_result().expect("valid GraphQL");
//! let printed = print_document(&doc);
//! assert!(printed.contains("query GetUser($id: ID!)"));
//! ```

pub mod ast;
pub mod compact_str;
mod diagnostics;
pub mod error;
pub mod lexer;
pub mod parser;
pub mod printer;
mod simd;
pub mod span;

pub use ast::{
    Argument, Definition, Directive, DirectiveDefinition, DirectiveExtension, DirectiveLocation,
    DirectiveLocationKind, Document, EnumTypeDefinition, EnumTypeExtension, EnumValueDefinition,
    Field, FieldDefinition, FragmentDefinition, FragmentSpread, InlineFragment,
    InputObjectTypeDefinition, InputObjectTypeExtension, InputValueDefinition,
    InterfaceTypeDefinition, InterfaceTypeExtension, Name, NullableType, ObjectField,
    ObjectTypeDefinition, ObjectTypeExtension, OperationDefinition, OperationType,
    ParseDirectiveLocationKindError, ParseOperationTypeError, RootOperationTypeDefinition,
    ScalarTypeDefinition, ScalarTypeExtension, SchemaCoordinate, SchemaDefinition, SchemaExtension,
    Selection, SelectionSet, StringValue, Type, TypeDefinition, TypeExtension, UnionTypeDefinition,
    UnionTypeExtension, Value, ValueKind, VariableDefinition,
};
pub use compact_str::CompactStr;
pub use error::{ParseError, ParseErrorKind};
pub use lexer::{Lexer, Token, TokenKind, dedent_block_string_lines};
pub use parser::{
    ParseOptions, ParseOutput, parse, parse_const_value, parse_executable, parse_field_set,
    parse_field_set_with_options, parse_schema_coordinate, parse_type, parse_type_system,
    parse_type_with_options, parse_value, parse_value_with_options, parse_with_options,
};
pub use printer::{
    PrintOptions, is_printable_as_block_string, print_document, print_document_compact,
    print_document_with_options, print_schema_coordinate, print_string, print_type, print_value,
};
pub use span::{SourceLocation, Span};
