//! GraphQL Abstract Syntax Tree (AST) with source spans on every node.

use std::fmt;
use std::str::FromStr;

use crate::compact_str::CompactStr;
use crate::span::Span;

/// A parsed GraphQL document containing executable and/or type system definitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Document {
    /// Top-level definitions in source order.
    pub definitions: Vec<Definition>,
    /// Span covering the entire document (from first to last definition, or empty).
    pub span: Span,
}

/// A top-level definition within a [`Document`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Definition {
    /// An executable operation (`query`, `mutation`, `subscription`, or shorthand `{ ... }`).
    Operation(OperationDefinition),
    /// A named fragment definition (`fragment Name on Type { ... }`).
    Fragment(FragmentDefinition),
    /// A `schema { ... }` definition.
    Schema(SchemaDefinition),
    /// A type definition (`scalar`, `type`, `interface`, `union`, `enum`, `input`).
    Type(TypeDefinition),
    /// A `directive @name ...` definition.
    Directive(DirectiveDefinition),
    /// An `extend schema ...` extension.
    SchemaExtension(SchemaExtension),
    /// An `extend <type> ...` extension.
    TypeExtension(TypeExtension),
    /// An `extend directive @name @dir ...` extension.
    DirectiveExtension(DirectiveExtension),
}

impl Definition {
    /// Return the source span of this definition.
    pub const fn span(&self) -> Span {
        match self {
            Self::Operation(d) => d.span,
            Self::Fragment(d) => d.span,
            Self::Schema(d) => d.span,
            Self::Type(d) => d.span(),
            Self::Directive(d) => d.span,
            Self::SchemaExtension(d) => d.span,
            Self::TypeExtension(d) => d.span(),
            Self::DirectiveExtension(d) => d.span,
        }
    }

    /// Return `true` if this is an executable definition (operation or fragment).
    pub const fn is_executable(&self) -> bool {
        matches!(self, Self::Operation(_) | Self::Fragment(_))
    }

    /// Return `true` if this is a type system definition or extension.
    pub const fn is_type_system(&self) -> bool {
        !self.is_executable()
    }
}

/// A GraphQL identifier (`Name`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Name {
    /// Identifier text.
    pub value: CompactStr,
    /// Source span of the identifier.
    pub span: Span,
}

impl Name {
    /// Create a new [`Name`] with the given text and span.
    #[inline]
    pub fn new(value: impl Into<CompactStr>, span: Span) -> Self {
        Self {
            value: value.into(),
            span,
        }
    }

    /// Return the identifier text as `&str`.
    #[inline]
    pub fn as_str(&self) -> &str {
        self.value.as_str()
    }
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.value.as_str())
    }
}

/// A decoded GraphQL string literal (used for descriptions and string values).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StringValue {
    /// Decoded semantic string content.
    pub value: CompactStr,
    /// Whether the string was written as a triple-quoted block string (`"""..."""`).
    pub block: bool,
    /// Source span of the string literal including delimiters.
    pub span: Span,
}

impl StringValue {
    /// Create a new [`StringValue`].
    #[inline]
    pub fn new(value: impl Into<CompactStr>, block: bool, span: Span) -> Self {
        Self {
            value: value.into(),
            block,
            span,
        }
    }
}

/// GraphQL operation kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OperationType {
    /// `query`
    Query,
    /// `mutation`
    Mutation,
    /// `subscription`
    Subscription,
}

impl OperationType {
    /// Return the GraphQL keyword for this operation type.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Query => "query",
            Self::Mutation => "mutation",
            Self::Subscription => "subscription",
        }
    }
}

/// Error returned when parsing an [`OperationType`] from a string fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseOperationTypeError;

impl fmt::Display for ParseOperationTypeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("unknown GraphQL operation type")
    }
}

impl std::error::Error for ParseOperationTypeError {}

impl FromStr for OperationType {
    type Err = ParseOperationTypeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "query" => Ok(Self::Query),
            "mutation" => Ok(Self::Mutation),
            "subscription" => Ok(Self::Subscription),
            _ => Err(ParseOperationTypeError),
        }
    }
}

impl fmt::Display for OperationType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An executable GraphQL operation definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationDefinition {
    /// Optional description (supported on non-shorthand operations in the current spec draft).
    pub description: Option<StringValue>,
    /// Operation kind (`query`, `mutation`, `subscription`).
    pub operation_type: OperationType,
    /// `true` if parsed from shorthand query syntax (`{ field }`).
    pub shorthand: bool,
    /// Optional operation name.
    pub name: Option<Name>,
    /// Variable definitions (`($id: ID! = "1" @dir)`).
    pub variable_definitions: Vec<VariableDefinition>,
    /// Directives applied to the operation.
    pub directives: Vec<Directive>,
    /// Root selection set.
    pub selection_set: SelectionSet,
    /// Source span of the entire operation definition.
    pub span: Span,
}

/// A variable definition inside an operation header (`"desc" $name: Type = default @dirs`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariableDefinition {
    /// Optional variable description (current spec draft).
    pub description: Option<StringValue>,
    /// Variable name (without the leading `$`).
    pub name: Name,
    /// Variable input type.
    pub ty: Type,
    /// Optional constant default value.
    pub default_value: Option<Value>,
    /// Directives applied to the variable definition.
    pub directives: Vec<Directive>,
    /// Source span from description (or `$`) through the end of the variable definition.
    pub span: Span,
}

/// A `{ ... }` selection set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectionSet {
    /// Selections within the braces.
    pub selections: Vec<Selection>,
    /// Source span from `{` through `}`.
    pub span: Span,
}

/// A single entry inside a [`SelectionSet`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Selection {
    /// A field selection (`alias: name(args) @dirs { ... }`).
    Field(Field),
    /// A named fragment spread (`...FragName @dirs`).
    FragmentSpread(FragmentSpread),
    /// An inline fragment (`... on Type @dirs { ... }`).
    InlineFragment(InlineFragment),
}

impl Selection {
    /// Return the source span of this selection.
    pub const fn span(&self) -> Span {
        match self {
            Self::Field(f) => f.span,
            Self::FragmentSpread(s) => s.span,
            Self::InlineFragment(i) => i.span,
        }
    }
}

/// A field selection inside a [`SelectionSet`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    /// Optional response alias (`alias:`).
    pub alias: Option<Name>,
    /// Field name.
    pub name: Name,
    /// Field arguments.
    pub arguments: Vec<Argument>,
    /// Directives applied to this field.
    pub directives: Vec<Directive>,
    /// Optional nested selection set.
    pub selection_set: Option<SelectionSet>,
    /// Source span of the entire field selection.
    pub span: Span,
}

/// A named argument (`name: value`) on a field or directive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Argument {
    /// Argument name.
    pub name: Name,
    /// Argument value.
    pub value: Value,
    /// Source span from argument name through value.
    pub span: Span,
}

/// A named fragment spread (`...FragmentName @dirs`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentSpread {
    /// Referenced fragment name.
    pub name: Name,
    /// Directives applied to the spread.
    pub directives: Vec<Directive>,
    /// Source span from `...` through the end of directives.
    pub span: Span,
}

/// An inline fragment (`... on Type @dirs { ... }`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineFragment {
    /// Optional type condition (`on TypeName`).
    pub type_condition: Option<Name>,
    /// Directives applied to the inline fragment.
    pub directives: Vec<Directive>,
    /// Selection set of the inline fragment.
    pub selection_set: SelectionSet,
    /// Source span from `...` through closing `}`.
    pub span: Span,
}

/// A named fragment definition (`"desc" fragment Name on Type @dirs { ... }`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentDefinition {
    /// Optional fragment description (current spec draft).
    pub description: Option<StringValue>,
    /// Fragment name (never `"on"`).
    pub name: Name,
    /// Type condition (`on TypeName`).
    pub type_condition: Name,
    /// Directives applied to the fragment definition.
    pub directives: Vec<Directive>,
    /// Selection set of the fragment.
    pub selection_set: SelectionSet,
    /// Source span from description (or `fragment`) through closing `}`.
    pub span: Span,
}

/// A GraphQL value (either executable or constant) with its source span.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Value {
    /// Value variant.
    pub kind: ValueKind,
    /// Source span of this value.
    pub span: Span,
}

impl Value {
    /// Create a new [`Value`].
    pub const fn new(kind: ValueKind, span: Span) -> Self {
        Self { kind, span }
    }

    /// If this value is an integer literal that fits in `i32`, return it.
    pub fn to_i32(&self) -> Option<i32> {
        match &self.kind {
            ValueKind::Int(s) => s.parse().ok(),
            _ => None,
        }
    }

    /// If this value is an integer literal that fits in `i64`, return it.
    pub fn to_i64(&self) -> Option<i64> {
        match &self.kind {
            ValueKind::Int(s) => s.parse().ok(),
            _ => None,
        }
    }

    /// If this value is a float or integer literal parseable as `f64`, return it.
    pub fn to_f64(&self) -> Option<f64> {
        match &self.kind {
            ValueKind::Float(s) | ValueKind::Int(s) => s.parse().ok(),
            _ => None,
        }
    }
}

/// Variants of a GraphQL [`Value`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValueKind {
    /// Variable reference (`$name`).
    Variable(Name),
    /// Integer literal stored as its exact source lexeme.
    Int(CompactStr),
    /// Floating-point literal stored as its exact source lexeme.
    Float(CompactStr),
    /// String or block string literal.
    String(StringValue),
    /// Boolean literal (`true` or `false`).
    Boolean(bool),
    /// Null literal (`null`).
    Null,
    /// Enum value identifier (never `true`, `false`, or `null`).
    Enum(Name),
    /// List value (`[v1, v2]`).
    List(Vec<Value>),
    /// Input object value (`{ a: 1, b: 2 }`).
    Object(Vec<ObjectField>),
}

/// A `name: value` entry inside an input object [`ValueKind::Object`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectField {
    /// Field name.
    pub name: Name,
    /// Field value.
    pub value: Value,
    /// Source span from field name through field value.
    pub span: Span,
}

/// A GraphQL type reference (`Named`, `Named!`, `[Type]`, `[Type]!`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Type {
    /// A nullable named type (`String`, `User`).
    Named(Name),
    /// A non-null named type (`String!`, `User!`), stored inline without heap allocation.
    NonNullNamed {
        /// Underlying named type.
        name: Name,
        /// Source span through `!`.
        span: Span,
    },
    /// A nullable list type (`[T]`).
    List {
        /// Element type.
        inner: Box<Type>,
        /// Source span from `[` through `]`.
        span: Span,
    },
    /// A non-null list type (`[T]!`).
    NonNullList {
        /// Element type inside `[...]`.
        inner: Box<Type>,
        /// Source span from `[` through `!`.
        span: Span,
    },
}

const _: () = assert!(
    std::mem::size_of::<Type>() <= std::mem::size_of::<Name>() + std::mem::size_of::<Span>()
);

/// Borrowed view of a [`Type`] with its top-level non-null marker (`!`) stripped.
///
/// Returned by [`Type::as_nullable`]. Implements [`fmt::Display`] to format the
/// nullable form (`String`, `[T]`, `[T!]`) without allocating.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullableType<'a> {
    /// A named type (`String`, `User`).
    Named(&'a Name),
    /// A list type (`[T]`), borrowing its element type.
    List(&'a Type),
}

impl fmt::Display for NullableType<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Named(name) => f.write_str(name.as_str()),
            Self::List(inner) => write!(f, "[{inner}]"),
        }
    }
}

impl Type {
    /// Wrap a nullable type in a non-null wrapper (`T!`).
    ///
    /// Idempotent: if `inner` is already non-null, it is returned unchanged with
    /// its original span.
    ///
    /// ```
    /// # use artemis_parser::{Name, Span, Type};
    /// let ty = Type::non_null(Type::Named(Name::new("ID", Span::new(0, 2))), Span::new(0, 3));
    /// assert_eq!(ty.to_string(), "ID!");
    /// ```
    #[inline]
    pub fn non_null(inner: Self, span: Span) -> Self {
        match inner {
            Self::Named(name) => Self::NonNullNamed { name, span },
            Self::List { inner, .. } => Self::NonNullList { inner, span },
            already @ (Self::NonNullNamed { .. } | Self::NonNullList { .. }) => already,
        }
    }

    /// Return `true` if this type is non-null at the top level (`T!` or `[T]!`).
    ///
    /// ```
    /// # use artemis_parser::parse_type;
    /// assert!(parse_type("String!").unwrap().is_non_null());
    /// ```
    #[inline]
    pub const fn is_non_null(&self) -> bool {
        matches!(self, Self::NonNullNamed { .. } | Self::NonNullList { .. })
    }

    /// Return `true` if this type is a list at the top level (`[T]` or `[T]!`),
    /// ignoring top-level nullability.
    ///
    /// ```
    /// # use artemis_parser::parse_type;
    /// assert!(parse_type("[String]!").unwrap().is_list());
    /// ```
    #[inline]
    pub const fn is_list(&self) -> bool {
        matches!(self, Self::List { .. } | Self::NonNullList { .. })
    }

    /// Return the innermost named type, unwrapping any list and non-null layers.
    ///
    /// ```
    /// # use artemis_parser::parse_type;
    /// assert_eq!(parse_type("[[String!]!]!").unwrap().type_name().as_str(), "String");
    /// ```
    #[inline]
    pub fn type_name(&self) -> &Name {
        let mut current = self;
        loop {
            match current {
                Self::Named(name) | Self::NonNullNamed { name, .. } => return name,
                Self::List { inner, .. } | Self::NonNullList { inner, .. } => current = inner,
            }
        }
    }

    /// Return the element type if this type is a list (`[T]` or `[T]!`), or
    /// `None` for a named type.
    ///
    /// ```
    /// # use artemis_parser::parse_type;
    /// assert_eq!(parse_type("[String!]!").unwrap().list_item().unwrap().to_string(), "String!");
    /// ```
    #[inline]
    pub fn list_item(&self) -> Option<&Self> {
        match self {
            Self::List { inner, .. } | Self::NonNullList { inner, .. } => Some(inner),
            Self::Named(_) | Self::NonNullNamed { .. } => None,
        }
    }

    /// Borrow this type with its top-level non-null marker (`!`) stripped.
    ///
    /// ```
    /// # use artemis_parser::parse_type;
    /// assert_eq!(parse_type("[String!]!").unwrap().as_nullable().to_string(), "[String!]");
    /// ```
    #[inline]
    pub fn as_nullable(&self) -> NullableType<'_> {
        match self {
            Self::Named(name) | Self::NonNullNamed { name, .. } => NullableType::Named(name),
            Self::List { inner, .. } | Self::NonNullList { inner, .. } => NullableType::List(inner),
        }
    }

    /// Return the source span of this type reference.
    #[inline]
    pub const fn span(&self) -> Span {
        match self {
            Self::Named(n) => n.span,
            Self::NonNullNamed { span, .. }
            | Self::List { span, .. }
            | Self::NonNullList { span, .. } => *span,
        }
    }
}

/// A directive application (`@name(args)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Directive {
    /// Directive name (without `@`).
    pub name: Name,
    /// Directive arguments.
    pub arguments: Vec<Argument>,
    /// Source span from `@` through closing `)` (or directive name).
    pub span: Span,
}

impl Directive {
    /// Look up a directive argument value by name.
    ///
    /// Only arguments written at the application site are present; defaults
    /// from the directive definition are not applied.
    #[inline]
    pub fn arg(&self, name: &str) -> Option<&Value> {
        self.arguments
            .iter()
            .find(|a| a.name.as_str() == name)
            .map(|a| &a.value)
    }

    /// Look up a string directive argument value by name.
    ///
    /// Returns `Some` only for [`ValueKind::String`] (not [`ValueKind::Enum`]).
    #[inline]
    pub fn arg_str(&self, name: &str) -> Option<&str> {
        match &self.arg(name)?.kind {
            ValueKind::String(s) => Some(s.value.as_str()),
            _ => None,
        }
    }

    /// Look up a boolean directive argument value by name.
    #[inline]
    pub fn arg_bool(&self, name: &str) -> Option<bool> {
        match &self.arg(name)?.kind {
            ValueKind::Boolean(b) => Some(*b),
            _ => None,
        }
    }

    /// Look up an integer directive argument value by name, parsed as `i64`.
    #[inline]
    pub fn arg_int(&self, name: &str) -> Option<i64> {
        self.arg(name).and_then(Value::to_i64)
    }

    /// Look up a numeric (`Float` or `Int`) directive argument value by name,
    /// returning `Some` if it parses as a finite `f64`.
    #[inline]
    pub fn arg_float(&self, name: &str) -> Option<f64> {
        self.arg(name)
            .and_then(Value::to_f64)
            .filter(|f| f.is_finite())
    }

    /// Look up an enum directive argument value by name.
    ///
    /// Returns `Some` only for [`ValueKind::Enum`] (not [`ValueKind::String`]).
    #[inline]
    pub fn arg_enum(&self, name: &str) -> Option<&str> {
        match &self.arg(name)?.kind {
            ValueKind::Enum(n) => Some(n.as_str()),
            _ => None,
        }
    }
}

/// A `schema` definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaDefinition {
    /// Optional schema description.
    pub description: Option<StringValue>,
    /// Directives applied to the schema.
    pub directives: Vec<Directive>,
    /// Root operation type mappings (`query: Query`, etc.).
    pub root_operation_types: Vec<RootOperationTypeDefinition>,
    /// Source span of the entire schema definition.
    pub span: Span,
}

/// A single root operation mapping (`query: Query`) inside a schema definition or extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootOperationTypeDefinition {
    /// Operation type (`query`, `mutation`, or `subscription`).
    pub operation_type: OperationType,
    /// Root object type name.
    pub type_name: Name,
    /// Source span from operation type through type name.
    pub span: Span,
}

/// A GraphQL type definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeDefinition {
    /// `scalar Name ...`
    Scalar(ScalarTypeDefinition),
    /// `type Name ...`
    Object(ObjectTypeDefinition),
    /// `interface Name ...`
    Interface(InterfaceTypeDefinition),
    /// `union Name ...`
    Union(UnionTypeDefinition),
    /// `enum Name ...`
    Enum(EnumTypeDefinition),
    /// `input Name ...`
    InputObject(InputObjectTypeDefinition),
}

impl TypeDefinition {
    /// Return the source span of this type definition.
    pub const fn span(&self) -> Span {
        match self {
            Self::Scalar(t) => t.span,
            Self::Object(t) => t.span,
            Self::Interface(t) => t.span,
            Self::Union(t) => t.span,
            Self::Enum(t) => t.span,
            Self::InputObject(t) => t.span,
        }
    }

    /// Return the name of the defined type.
    pub const fn name(&self) -> &Name {
        match self {
            Self::Scalar(t) => &t.name,
            Self::Object(t) => &t.name,
            Self::Interface(t) => &t.name,
            Self::Union(t) => &t.name,
            Self::Enum(t) => &t.name,
            Self::InputObject(t) => &t.name,
        }
    }
}

/// A `scalar` type definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScalarTypeDefinition {
    /// Optional description.
    pub description: Option<StringValue>,
    /// Scalar type name.
    pub name: Name,
    /// Directives applied to the scalar.
    pub directives: Vec<Directive>,
    /// Source span of the definition.
    pub span: Span,
}

/// An object `type` definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectTypeDefinition {
    /// Optional description.
    pub description: Option<StringValue>,
    /// Object type name.
    pub name: Name,
    /// Implemented interfaces (`implements A & B`).
    pub interfaces: Vec<Name>,
    /// Directives applied to the object type.
    pub directives: Vec<Directive>,
    /// Field definitions.
    pub fields: Vec<FieldDefinition>,
    /// Source span of the definition.
    pub span: Span,
}

/// A field definition on an object or interface type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldDefinition {
    /// Optional description.
    pub description: Option<StringValue>,
    /// Field name.
    pub name: Name,
    /// Argument definitions.
    pub arguments: Vec<InputValueDefinition>,
    /// Return type.
    pub ty: Type,
    /// Directives applied to the field.
    pub directives: Vec<Directive>,
    /// Source span of the field definition.
    pub span: Span,
}

/// An input value definition (field argument, directive argument, or input object field).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputValueDefinition {
    /// Optional description.
    pub description: Option<StringValue>,
    /// Input value name.
    pub name: Name,
    /// Input type.
    pub ty: Type,
    /// Optional constant default value.
    pub default_value: Option<Value>,
    /// Directives applied to the input value.
    pub directives: Vec<Directive>,
    /// Source span of the input value definition.
    pub span: Span,
}

/// An `interface` type definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InterfaceTypeDefinition {
    /// Optional description.
    pub description: Option<StringValue>,
    /// Interface name.
    pub name: Name,
    /// Implemented parent interfaces (`implements A & B`).
    pub interfaces: Vec<Name>,
    /// Directives applied to the interface.
    pub directives: Vec<Directive>,
    /// Field definitions.
    pub fields: Vec<FieldDefinition>,
    /// Source span of the definition.
    pub span: Span,
}

/// A `union` type definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnionTypeDefinition {
    /// Optional description.
    pub description: Option<StringValue>,
    /// Union type name.
    pub name: Name,
    /// Directives applied to the union.
    pub directives: Vec<Directive>,
    /// Member object type names.
    pub member_types: Vec<Name>,
    /// Source span of the definition.
    pub span: Span,
}

/// An `enum` type definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumTypeDefinition {
    /// Optional description.
    pub description: Option<StringValue>,
    /// Enum type name.
    pub name: Name,
    /// Directives applied to the enum.
    pub directives: Vec<Directive>,
    /// Enum value definitions.
    pub values: Vec<EnumValueDefinition>,
    /// Source span of the definition.
    pub span: Span,
}

/// A single value inside an `enum` definition or extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumValueDefinition {
    /// Optional description.
    pub description: Option<StringValue>,
    /// Enum value name (never `true`, `false`, or `null`).
    pub name: Name,
    /// Directives applied to the enum value.
    pub directives: Vec<Directive>,
    /// Source span of the enum value definition.
    pub span: Span,
}

/// An `input` object type definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputObjectTypeDefinition {
    /// Optional description.
    pub description: Option<StringValue>,
    /// Input object type name.
    pub name: Name,
    /// Directives applied to the input object (e.g. `@oneOf`).
    pub directives: Vec<Directive>,
    /// Input field definitions.
    pub fields: Vec<InputValueDefinition>,
    /// Source span of the definition.
    pub span: Span,
}

/// A `directive` definition (`directive @name(args) @dirs repeatable? on LOCATIONS`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectiveDefinition {
    /// Optional description.
    pub description: Option<StringValue>,
    /// Directive name (without `@`).
    pub name: Name,
    /// Directive argument definitions.
    pub arguments: Vec<InputValueDefinition>,
    /// Directives applied to this directive definition (current spec draft).
    pub directives: Vec<Directive>,
    /// Whether the directive is marked `repeatable`.
    pub repeatable: bool,
    /// Allowed directive locations.
    pub locations: Vec<DirectiveLocation>,
    /// Source span of the definition.
    pub span: Span,
}

/// A directive location node with its source span.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DirectiveLocation {
    /// Spec-defined location kind.
    pub kind: DirectiveLocationKind,
    /// Source span of the location name.
    pub span: Span,
}

/// All executable and type-system directive locations from the GraphQL specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DirectiveLocationKind {
    // Executable directive locations
    /// `QUERY`
    Query,
    /// `MUTATION`
    Mutation,
    /// `SUBSCRIPTION`
    Subscription,
    /// `FIELD`
    Field,
    /// `FRAGMENT_DEFINITION`
    FragmentDefinition,
    /// `FRAGMENT_SPREAD`
    FragmentSpread,
    /// `INLINE_FRAGMENT`
    InlineFragment,
    /// `VARIABLE_DEFINITION`
    VariableDefinition,
    // Type system directive locations
    /// `SCHEMA`
    Schema,
    /// `SCALAR`
    Scalar,
    /// `OBJECT`
    Object,
    /// `FIELD_DEFINITION`
    FieldDefinition,
    /// `ARGUMENT_DEFINITION`
    ArgumentDefinition,
    /// `INTERFACE`
    Interface,
    /// `UNION`
    Union,
    /// `ENUM`
    Enum,
    /// `ENUM_VALUE`
    EnumValue,
    /// `INPUT_OBJECT`
    InputObject,
    /// `INPUT_FIELD_DEFINITION`
    InputFieldDefinition,
    /// `DIRECTIVE_DEFINITION`
    DirectiveDefinition,
}

/// Error returned when parsing a [`DirectiveLocationKind`] from a string fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseDirectiveLocationKindError;

impl fmt::Display for ParseDirectiveLocationKindError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("unknown GraphQL directive location")
    }
}

impl std::error::Error for ParseDirectiveLocationKindError {}

impl FromStr for DirectiveLocationKind {
    type Err = ParseDirectiveLocationKindError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "QUERY" => Ok(Self::Query),
            "MUTATION" => Ok(Self::Mutation),
            "SUBSCRIPTION" => Ok(Self::Subscription),
            "FIELD" => Ok(Self::Field),
            "FRAGMENT_DEFINITION" => Ok(Self::FragmentDefinition),
            "FRAGMENT_SPREAD" => Ok(Self::FragmentSpread),
            "INLINE_FRAGMENT" => Ok(Self::InlineFragment),
            "VARIABLE_DEFINITION" => Ok(Self::VariableDefinition),
            "SCHEMA" => Ok(Self::Schema),
            "SCALAR" => Ok(Self::Scalar),
            "OBJECT" => Ok(Self::Object),
            "FIELD_DEFINITION" => Ok(Self::FieldDefinition),
            "ARGUMENT_DEFINITION" => Ok(Self::ArgumentDefinition),
            "INTERFACE" => Ok(Self::Interface),
            "UNION" => Ok(Self::Union),
            "ENUM" => Ok(Self::Enum),
            "ENUM_VALUE" => Ok(Self::EnumValue),
            "INPUT_OBJECT" => Ok(Self::InputObject),
            "INPUT_FIELD_DEFINITION" => Ok(Self::InputFieldDefinition),
            "DIRECTIVE_DEFINITION" => Ok(Self::DirectiveDefinition),
            _ => Err(ParseDirectiveLocationKindError),
        }
    }
}

impl DirectiveLocationKind {
    /// Return the GraphQL specification name of this directive location.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Query => "QUERY",
            Self::Mutation => "MUTATION",
            Self::Subscription => "SUBSCRIPTION",
            Self::Field => "FIELD",
            Self::FragmentDefinition => "FRAGMENT_DEFINITION",
            Self::FragmentSpread => "FRAGMENT_SPREAD",
            Self::InlineFragment => "INLINE_FRAGMENT",
            Self::VariableDefinition => "VARIABLE_DEFINITION",
            Self::Schema => "SCHEMA",
            Self::Scalar => "SCALAR",
            Self::Object => "OBJECT",
            Self::FieldDefinition => "FIELD_DEFINITION",
            Self::ArgumentDefinition => "ARGUMENT_DEFINITION",
            Self::Interface => "INTERFACE",
            Self::Union => "UNION",
            Self::Enum => "ENUM",
            Self::EnumValue => "ENUM_VALUE",
            Self::InputObject => "INPUT_OBJECT",
            Self::InputFieldDefinition => "INPUT_FIELD_DEFINITION",
            Self::DirectiveDefinition => "DIRECTIVE_DEFINITION",
        }
    }
}

impl fmt::Display for DirectiveLocationKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An `extend schema` extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaExtension {
    /// Directives added to the schema.
    pub directives: Vec<Directive>,
    /// Root operation types added to the schema.
    pub root_operation_types: Vec<RootOperationTypeDefinition>,
    /// Source span of the extension.
    pub span: Span,
}

/// A GraphQL type extension (`extend scalar|type|interface|union|enum|input`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeExtension {
    /// `extend scalar Name @dir`
    Scalar(ScalarTypeExtension),
    /// `extend type Name ...`
    Object(ObjectTypeExtension),
    /// `extend interface Name ...`
    Interface(InterfaceTypeExtension),
    /// `extend union Name ...`
    Union(UnionTypeExtension),
    /// `extend enum Name ...`
    Enum(EnumTypeExtension),
    /// `extend input Name ...`
    InputObject(InputObjectTypeExtension),
}

impl TypeExtension {
    /// Return the source span of this type extension.
    pub const fn span(&self) -> Span {
        match self {
            Self::Scalar(t) => t.span,
            Self::Object(t) => t.span,
            Self::Interface(t) => t.span,
            Self::Union(t) => t.span,
            Self::Enum(t) => t.span,
            Self::InputObject(t) => t.span,
        }
    }

    /// Return the name of the extended type.
    pub const fn name(&self) -> &Name {
        match self {
            Self::Scalar(t) => &t.name,
            Self::Object(t) => &t.name,
            Self::Interface(t) => &t.name,
            Self::Union(t) => &t.name,
            Self::Enum(t) => &t.name,
            Self::InputObject(t) => &t.name,
        }
    }
}

/// An `extend scalar` extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScalarTypeExtension {
    /// Extended scalar name.
    pub name: Name,
    /// Directives added to the scalar.
    pub directives: Vec<Directive>,
    /// Source span of the extension.
    pub span: Span,
}

/// An `extend type` extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectTypeExtension {
    /// Extended object type name.
    pub name: Name,
    /// Additional implemented interfaces.
    pub interfaces: Vec<Name>,
    /// Directives added to the object type.
    pub directives: Vec<Directive>,
    /// Additional field definitions.
    pub fields: Vec<FieldDefinition>,
    /// Source span of the extension.
    pub span: Span,
}

/// An `extend interface` extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InterfaceTypeExtension {
    /// Extended interface name.
    pub name: Name,
    /// Additional implemented interfaces.
    pub interfaces: Vec<Name>,
    /// Directives added to the interface.
    pub directives: Vec<Directive>,
    /// Additional field definitions.
    pub fields: Vec<FieldDefinition>,
    /// Source span of the extension.
    pub span: Span,
}

/// An `extend union` extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnionTypeExtension {
    /// Extended union name.
    pub name: Name,
    /// Directives added to the union.
    pub directives: Vec<Directive>,
    /// Additional union member types.
    pub member_types: Vec<Name>,
    /// Source span of the extension.
    pub span: Span,
}

/// An `extend enum` extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumTypeExtension {
    /// Extended enum name.
    pub name: Name,
    /// Directives added to the enum.
    pub directives: Vec<Directive>,
    /// Additional enum value definitions.
    pub values: Vec<EnumValueDefinition>,
    /// Source span of the extension.
    pub span: Span,
}

/// An `extend input` extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputObjectTypeExtension {
    /// Extended input object name.
    pub name: Name,
    /// Directives added to the input object.
    pub directives: Vec<Directive>,
    /// Additional input field definitions.
    pub fields: Vec<InputValueDefinition>,
    /// Source span of the extension.
    pub span: Span,
}

/// An `extend directive` extension (`extend directive @name @dir`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectiveExtension {
    /// Extended directive name (without `@`).
    pub name: Name,
    /// Directives added to the directive definition.
    pub directives: Vec<Directive>,
    /// Source span of the extension.
    pub span: Span,
}

/// A GraphQL Schema Coordinate (e.g. `User`, `User.name`, `User.posts(first:)`,
/// `@deprecated`, `@deprecated(reason:)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaCoordinate {
    /// `Name` (references a named type).
    Type {
        /// Type name.
        type_name: Name,
        /// Source span.
        span: Span,
    },
    /// `Name.Name` (references a field, input field, or enum value on a type).
    Member {
        /// Type name.
        type_name: Name,
        /// Member name.
        member_name: Name,
        /// Source span.
        span: Span,
    },
    /// `Name.Name(Name:)` (references an argument on a field).
    Argument {
        /// Type name.
        type_name: Name,
        /// Member (field) name.
        member_name: Name,
        /// Argument name.
        argument_name: Name,
        /// Source span.
        span: Span,
    },
    /// `@Name` (references a directive).
    Directive {
        /// Directive name (without `@`).
        directive_name: Name,
        /// Source span.
        span: Span,
    },
    /// `@Name(Name:)` (references an argument on a directive).
    DirectiveArgument {
        /// Directive name (without `@`).
        directive_name: Name,
        /// Argument name.
        argument_name: Name,
        /// Source span.
        span: Span,
    },
}

impl SchemaCoordinate {
    /// Return the source span of this schema coordinate.
    pub const fn span(&self) -> Span {
        match self {
            Self::Type { span, .. }
            | Self::Member { span, .. }
            | Self::Argument { span, .. }
            | Self::Directive { span, .. }
            | Self::DirectiveArgument { span, .. } => *span,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Name, NullableType, Span, Type};
    use crate::parse_type;

    #[test]
    fn type_accessors_all_variants() {
        let named = parse_type("String").unwrap();
        assert!(!named.is_non_null());
        assert!(!named.is_list());
        assert_eq!(named.type_name().as_str(), "String");
        assert_eq!(named.type_name().span, Span::new(0, 6));
        assert!(named.list_item().is_none());
        assert!(matches!(named.as_nullable(), NullableType::Named(n) if n.as_str() == "String"));
        assert_eq!(named.as_nullable().to_string(), "String");

        let nn_named = parse_type("String!").unwrap();
        assert!(nn_named.is_non_null());
        assert!(!nn_named.is_list());
        assert_eq!(nn_named.type_name().as_str(), "String");
        assert_eq!(nn_named.type_name().span, Span::new(0, 6));
        assert_eq!(nn_named.span(), Span::new(0, 7));
        assert!(nn_named.list_item().is_none());
        assert!(matches!(nn_named.as_nullable(), NullableType::Named(n) if n.as_str() == "String"));
        assert_eq!(nn_named.as_nullable().to_string(), "String");

        let list = parse_type("[Int!]").unwrap();
        assert!(!list.is_non_null());
        assert!(list.is_list());
        assert_eq!(list.type_name().as_str(), "Int");
        assert_eq!(list.type_name().span, Span::new(1, 4));
        assert_eq!(list.list_item().unwrap().to_string(), "Int!");
        assert!(matches!(list.as_nullable(), NullableType::List(inner) if inner.is_non_null()));
        assert_eq!(list.as_nullable().to_string(), "[Int!]");

        let nn_list = parse_type("[Int]!").unwrap();
        assert!(nn_list.is_non_null());
        assert!(nn_list.is_list());
        assert_eq!(nn_list.type_name().as_str(), "Int");
        assert_eq!(nn_list.type_name().span, Span::new(1, 4));
        assert_eq!(nn_list.span(), Span::new(0, 6));
        assert_eq!(nn_list.list_item().unwrap().to_string(), "Int");
        assert!(matches!(nn_list.as_nullable(), NullableType::List(inner) if !inner.is_non_null()));
        assert_eq!(nn_list.as_nullable().to_string(), "[Int]");
    }

    #[test]
    fn type_accessors_nested() {
        let nested = parse_type("[[T!]]!").unwrap();
        assert!(nested.is_non_null());
        assert!(nested.is_list());
        assert_eq!(nested.type_name().as_str(), "T");
        assert_eq!(nested.type_name().span, Span::new(2, 3));
        assert_eq!(nested.as_nullable().to_string(), "[[T!]]");

        let middle = nested.list_item().expect("outer list item");
        assert!(!middle.is_non_null());
        assert!(middle.is_list());
        assert_eq!(middle.to_string(), "[T!]");
        assert_eq!(middle.as_nullable().to_string(), "[T!]");
        assert_eq!(middle.type_name().as_str(), "T");

        let leaf = middle.list_item().expect("inner list item");
        assert!(leaf.is_non_null());
        assert!(!leaf.is_list());
        assert!(leaf.list_item().is_none());
        assert_eq!(leaf.to_string(), "T!");
        assert_eq!(leaf.as_nullable().to_string(), "T");
        assert_eq!(leaf.type_name().as_str(), "T");
    }

    #[test]
    fn type_non_null_is_idempotent_and_preserves_span() {
        let named_span = Span::new(10, 14);
        let first_span = Span::new(10, 15);
        let second_span = Span::new(99, 100);

        let named = Type::Named(Name::new("User", named_span));
        let nn = Type::non_null(named, first_span);
        assert_eq!(nn.span(), first_span);
        let double_nn = Type::non_null(nn.clone(), second_span);
        assert_eq!(double_nn, nn);
        assert_eq!(double_nn.span(), first_span);

        let list = Type::List {
            inner: Box::new(Type::Named(Name::new("User", named_span))),
            span: Span::new(9, 15),
        };
        let list_first_span = Span::new(9, 16);
        let nn_list = Type::non_null(list, list_first_span);
        assert_eq!(nn_list.span(), list_first_span);
        let double_nn_list = Type::non_null(nn_list.clone(), second_span);
        assert_eq!(double_nn_list, nn_list);
        assert_eq!(double_nn_list.span(), list_first_span);
    }

    #[test]
    fn ast_node_sizes_do_not_grow() {
        use std::mem::size_of;
        assert!(size_of::<Name>() <= 32);
        assert!(size_of::<super::StringValue>() <= 40);
        assert!(size_of::<Type>() <= 40);
        assert!(size_of::<super::Value>() <= 48);
        assert!(size_of::<super::Field>() <= 152);
        assert!(size_of::<super::Selection>() <= 152);
        assert!(size_of::<super::FieldDefinition>() <= 168);
        assert!(size_of::<super::InputValueDefinition>() <= 192);
        assert!(size_of::<super::OperationDefinition>() <= 168);
        assert!(size_of::<super::ObjectTypeDefinition>() <= 152);
        assert!(size_of::<super::Definition>() <= 176);
    }

    #[test]
    fn ast_directive_argument_helpers() {
        let doc = crate::parse_type_system(
            r#"
            type Widget @meta(
                s: "hello"
                block: """world"""
                bTrue: true
                bFalse: false
                pos: 42
                neg: -7
                huge: 999999999999999999999999999
                f: 2.5
                inf: 1e500
                e: ACTIVE
                n: null
            ) {
                id: ID!
            }
            "#,
        )
        .into_result()
        .expect("valid SDL");

        let super::Definition::Type(super::TypeDefinition::Object(obj)) = &doc.definitions[0]
        else {
            panic!("expected object type definition");
        };
        let dir = &obj.directives[0];

        assert!(dir.arg("s").is_some());
        assert!(dir.arg("missing").is_none());

        assert_eq!(dir.arg_str("s"), Some("hello"));
        assert_eq!(dir.arg_str("block"), Some("world"));
        assert_eq!(dir.arg_str("e"), None);
        assert_eq!(dir.arg_str("pos"), None);
        assert_eq!(dir.arg_str("n"), None);
        assert_eq!(dir.arg_str("missing"), None);

        assert_eq!(dir.arg_bool("bTrue"), Some(true));
        assert_eq!(dir.arg_bool("bFalse"), Some(false));
        assert_eq!(dir.arg_bool("s"), None);
        assert_eq!(dir.arg_bool("pos"), None);
        assert_eq!(dir.arg_bool("missing"), None);

        assert_eq!(dir.arg_int("pos"), Some(42));
        assert_eq!(dir.arg_int("neg"), Some(-7));
        assert_eq!(dir.arg_int("huge"), None);
        assert_eq!(dir.arg_int("f"), None);
        assert_eq!(dir.arg_int("s"), None);
        assert_eq!(dir.arg_int("missing"), None);

        assert_eq!(
            dir.arg_float("f").map(f64::to_bits),
            Some(2.5_f64.to_bits())
        );
        assert_eq!(
            dir.arg_float("pos").map(f64::to_bits),
            Some(42.0_f64.to_bits())
        );
        assert_eq!(
            dir.arg_float("neg").map(f64::to_bits),
            Some((-7.0_f64).to_bits())
        );
        assert_eq!(dir.arg_float("inf"), None);
        assert_eq!(dir.arg_float("s"), None);
        assert_eq!(dir.arg_float("bTrue"), None);
        assert_eq!(dir.arg_float("missing"), None);

        assert_eq!(dir.arg_enum("e"), Some("ACTIVE"));
        assert_eq!(dir.arg_enum("s"), None);
        assert_eq!(dir.arg_enum("bTrue"), None);
        assert_eq!(dir.arg_enum("n"), None);
        assert_eq!(dir.arg_enum("missing"), None);
    }
}
