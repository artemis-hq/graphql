//! GraphQL type system definitions, schema representation, and scalar coercion hooks.

use std::fmt;
use std::sync::Arc;

use artemis_parser as ast;

use crate::error::FieldError;
use crate::map::OrderedMap;
use crate::resolver::ResolverRegistry;
use crate::value::Value;

/// A GraphQL type reference (`Named`, `[T]`, `T!`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TypeRef {
    /// Named type (`String`, `User`, etc.).
    Named(String),
    /// List type (`[T]`).
    List(Box<TypeRef>),
    /// Non-null type (`T!`).
    NonNull(Box<TypeRef>),
}

impl TypeRef {
    /// Create a named type reference.
    pub fn named(name: impl Into<String>) -> Self {
        Self::Named(name.into())
    }

    /// Wrap this type in a list (`[Self]`).
    pub fn list(inner: Self) -> Self {
        Self::List(Box::new(inner))
    }

    /// Wrap this type in a non-null wrapper (`Self!`).
    pub fn non_null(inner: Self) -> Self {
        Self::NonNull(Box::new(inner))
    }

    /// Convert an AST [`ast::Type`] into a [`TypeRef`].
    pub fn from_ast(ty: &ast::Type) -> Self {
        let base = match ty.as_nullable() {
            ast::NullableType::Named(n) => Self::Named(n.as_str().to_owned()),
            ast::NullableType::List(inner) => Self::List(Box::new(Self::from_ast(inner))),
        };
        if ty.is_non_null() {
            Self::NonNull(Box::new(base))
        } else {
            base
        }
    }

    /// Convert an owned AST [`ast::Type`] into a [`TypeRef`] without cloning type names.
    pub(crate) fn from_ast_owned(ty: ast::Type) -> Self {
        let non_null = ty.is_non_null();
        let base = match ty {
            ast::Type::Named(n) | ast::Type::NonNullNamed { name: n, .. } => {
                Self::Named(String::from(n.value))
            }
            ast::Type::List { inner, .. } | ast::Type::NonNullList { inner, .. } => {
                Self::List(Box::new(Self::from_ast_owned(*inner)))
            }
        };
        if non_null {
            Self::NonNull(Box::new(base))
        } else {
            base
        }
    }

    /// Return the innermost named type name.
    pub fn type_name(&self) -> &str {
        match self {
            Self::Named(n) => n,
            Self::List(inner) | Self::NonNull(inner) => inner.type_name(),
        }
    }

    /// Return the innermost named type name (alias for [`TypeRef::type_name`]).
    #[inline]
    pub fn named_type(&self) -> &str {
        self.type_name()
    }

    /// Return `true` if the outermost wrapper is [`TypeRef::NonNull`].
    #[inline]
    pub const fn is_non_null(&self) -> bool {
        matches!(self, Self::NonNull(_))
    }

    /// Return `true` if this type is a list at the top level (`[T]` or `[T]!`),
    /// ignoring top-level nullability.
    #[inline]
    pub const fn is_list(&self) -> bool {
        matches!(self.nullable_type(), Self::List(_))
    }

    /// Return the element type if this type is a list (`[T]` or `[T]!`),
    /// unwrapping any top-level `NonNull` wrapper first, or `None` for a named type.
    #[inline]
    pub fn list_item_type(&self) -> Option<&Self> {
        match self.nullable_type() {
            Self::List(inner) => Some(inner),
            Self::Named(_) | Self::NonNull(_) => None,
        }
    }

    /// Return `true` if this type is a list (`[T]` or `[T]!`) whose element type
    /// is non-null (`[T!]` or `[T!]!`).
    #[inline]
    pub fn is_list_item_non_null(&self) -> bool {
        self.list_item_type().is_some_and(Self::is_non_null)
    }

    /// Unwrap one layer of `NonNull`, if present.
    #[inline]
    pub const fn nullable_type(&self) -> &Self {
        match self {
            Self::NonNull(inner) => inner,
            other => other,
        }
    }
}

impl fmt::Display for TypeRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Named(n) => f.write_str(n),
            Self::List(inner) => write!(f, "[{inner}]"),
            Self::NonNull(inner) => write!(f, "{inner}!"),
        }
    }
}

/// Custom coercion behavior for a GraphQL scalar type.
pub trait ScalarCoercer: Send + Sync {
    /// Coerce a runtime resolver return value into its serialized GraphQL representation.
    fn serialize(&self, value: &Value) -> Result<Value, FieldError>;

    /// Coerce an external input variable value into the scalar's internal representation.
    fn parse_value(&self, value: &Value) -> Result<Value, FieldError>;

    /// Coerce a constant GraphQL AST literal into the scalar's internal representation.
    fn parse_literal(&self, literal: &ast::Value) -> Result<Value, FieldError> {
        let Some(val) = Value::from_const_ast(literal) else {
            return Err(FieldError::new("expected constant scalar literal"));
        };
        self.parse_value(&val)
    }
}

/// A directive applied to a schema definition (type, field, arg, enum value, etc.).
#[derive(Debug, Clone, PartialEq)]
pub struct AppliedDirective {
    /// Directive name (without `@`).
    pub name: String,
    /// Raw AST arguments preserved for schema inspection / federation extensions.
    pub arguments: OrderedMap<String, Value>,
}

impl AppliedDirective {
    /// Look up a directive argument value by name.
    ///
    /// Only arguments written at the application site are present: an omitted
    /// argument returns `None` even if its definition declares a default (see
    /// [`InputValueDef::default_value`]).
    #[inline]
    pub fn arg(&self, name: &str) -> Option<&Value> {
        self.arguments.get_str(name)
    }

    /// Look up a string directive argument value by name.
    ///
    /// Returns `Some` only for [`Value::String`] or [`Value::SharedStr`] (not [`Value::Enum`]).
    #[inline]
    pub fn arg_str(&self, name: &str) -> Option<&str> {
        match self.arg(name)? {
            Value::String(s) => Some(s.as_str()),
            Value::SharedStr(s) => Some(s.as_ref()),
            _ => None,
        }
    }

    /// Look up a boolean directive argument value by name.
    #[inline]
    pub fn arg_bool(&self, name: &str) -> Option<bool> {
        self.arg(name).and_then(Value::as_bool)
    }

    /// Look up an integer directive argument value by name.
    #[inline]
    pub fn arg_int(&self, name: &str) -> Option<i64> {
        self.arg(name).and_then(Value::as_i64)
    }

    /// Look up a numeric (`Float` or `Int`) directive argument value by name as `f64`.
    #[inline]
    pub fn arg_float(&self, name: &str) -> Option<f64> {
        self.arg(name).and_then(Value::as_f64)
    }

    /// Look up an enum directive argument value by name.
    ///
    /// Returns `Some` only for [`Value::Enum`] (not [`Value::String`] or [`Value::SharedStr`]).
    #[inline]
    pub fn arg_enum(&self, name: &str) -> Option<&str> {
        match self.arg(name)? {
            Value::Enum(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Look up a list directive argument value by name.
    #[inline]
    pub fn arg_list(&self, name: &str) -> Option<&[Value]> {
        self.arg(name).and_then(Value::as_list)
    }
}

/// Deprecation metadata parsed from `@deprecated(reason: ...)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Deprecation {
    /// Optional deprecation reason (defaults to `"No longer supported"`).
    pub reason: Option<String>,
}

/// Definition of a GraphQL scalar type.
#[derive(Clone)]
pub struct ScalarType {
    /// Scalar type name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Optional `@specifiedBy(url: ...)` URL.
    pub specified_by_url: Option<String>,
    /// Applied directives.
    pub directives: Vec<AppliedDirective>,
    /// Optional custom coercer (built-in scalars are handled directly by the engine).
    pub coercer: Option<Arc<dyn ScalarCoercer>>,
}

impl fmt::Debug for ScalarType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScalarType")
            .field("name", &self.name)
            .field("description", &self.description)
            .field("specified_by_url", &self.specified_by_url)
            .field("directives", &self.directives)
            .field("coercer", &self.coercer.as_ref().map(|_| ".."))
            .finish()
    }
}

/// Definition of a GraphQL object type (`type Name ...`).
#[derive(Debug, Clone)]
pub struct ObjectType {
    /// Object type name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Implemented interface names in declaration order.
    pub interfaces: Vec<String>,
    /// Field definitions in declaration order.
    pub fields: OrderedMap<String, FieldDef>,
    /// Applied directives.
    pub directives: Vec<AppliedDirective>,
}

/// Definition of a GraphQL interface type (`interface Name ...`).
#[derive(Debug, Clone)]
pub struct InterfaceType {
    /// Interface type name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Implemented parent interface names in declaration order.
    pub interfaces: Vec<String>,
    /// Field definitions in declaration order.
    pub fields: OrderedMap<String, FieldDef>,
    /// Applied directives.
    pub directives: Vec<AppliedDirective>,
}

/// Definition of a GraphQL union type (`union Name = A | B`).
#[derive(Debug, Clone)]
pub struct UnionType {
    /// Union type name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Member object type names in declaration order.
    pub possible_types: Vec<String>,
    /// Applied directives.
    pub directives: Vec<AppliedDirective>,
}

/// Definition of a GraphQL enum type (`enum Name { ... }`).
#[derive(Debug, Clone)]
pub struct EnumType {
    /// Enum type name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Enum values in declaration order.
    pub values: OrderedMap<String, EnumValueDef>,
    /// Applied directives.
    pub directives: Vec<AppliedDirective>,
}

/// A single enum value definition.
#[derive(Debug, Clone)]
pub struct EnumValueDef {
    /// Enum value identifier.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Deprecation metadata if `@deprecated` is applied.
    pub deprecation: Option<Deprecation>,
    /// Applied directives.
    pub directives: Vec<AppliedDirective>,
}

/// Definition of a GraphQL input object type (`input Name { ... }`).
#[derive(Debug, Clone)]
pub struct InputObjectType {
    /// Input object type name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Whether the `@oneOf` directive is applied.
    pub is_one_of: bool,
    /// Input fields in declaration order.
    pub fields: OrderedMap<String, InputValueDef>,
    /// Applied directives.
    pub directives: Vec<AppliedDirective>,
}

/// Definition of a field on an [`ObjectType`] or [`InterfaceType`].
#[derive(Debug, Clone)]
pub struct FieldDef {
    /// Field name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Argument definitions in declaration order.
    pub arguments: OrderedMap<String, InputValueDef>,
    /// Return type.
    pub ty: TypeRef,
    /// Deprecation metadata if `@deprecated` is applied.
    pub deprecation: Option<Deprecation>,
    /// Applied directives.
    pub directives: Vec<AppliedDirective>,
}

/// Definition of an input value (field argument, directive argument, or input object field).
#[derive(Debug, Clone)]
pub struct InputValueDef {
    /// Input value name.
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Input type.
    pub ty: TypeRef,
    /// Optional default value (preserved as both AST for introspection printing and runtime Value).
    pub default_value: Option<Value>,
    /// Original AST default value literal (if defined in SDL) for exact introspection printing.
    pub default_value_ast: Option<ast::Value>,
    /// Deprecation metadata if `@deprecated` is applied.
    pub deprecation: Option<Deprecation>,
    /// Applied directives.
    pub directives: Vec<AppliedDirective>,
}

/// Definition of a GraphQL directive (`directive @name ... on LOCATIONS`).
#[derive(Debug, Clone)]
pub struct DirectiveDef {
    /// Directive name (without `@`).
    pub name: String,
    /// Optional description.
    pub description: Option<String>,
    /// Argument definitions in declaration order.
    pub arguments: OrderedMap<String, InputValueDef>,
    /// Whether the directive is `repeatable`.
    pub is_repeatable: bool,
    /// Allowed directive locations.
    pub locations: Vec<ast::DirectiveLocationKind>,
    /// Deprecation metadata if `@deprecated` is applied.
    pub deprecation: Option<Deprecation>,
    /// Applied directives (from definition and `extend directive` extensions).
    pub directives: Vec<AppliedDirective>,
}

/// Any named GraphQL type definition in a [`Schema`].
#[derive(Debug, Clone)]
pub enum TypeDef {
    /// Scalar type.
    Scalar(ScalarType),
    /// Object type.
    Object(ObjectType),
    /// Interface type.
    Interface(InterfaceType),
    /// Union type.
    Union(UnionType),
    /// Enum type.
    Enum(EnumType),
    /// Input object type.
    InputObject(InputObjectType),
}

impl TypeDef {
    /// Return the type's name.
    pub fn name(&self) -> &str {
        match self {
            Self::Scalar(t) => &t.name,
            Self::Object(t) => &t.name,
            Self::Interface(t) => &t.name,
            Self::Union(t) => &t.name,
            Self::Enum(t) => &t.name,
            Self::InputObject(t) => &t.name,
        }
    }

    /// Return the type's optional description.
    pub fn description(&self) -> Option<&str> {
        match self {
            Self::Scalar(t) => t.description.as_deref(),
            Self::Object(t) => t.description.as_deref(),
            Self::Interface(t) => t.description.as_deref(),
            Self::Union(t) => t.description.as_deref(),
            Self::Enum(t) => t.description.as_deref(),
            Self::InputObject(t) => t.description.as_deref(),
        }
    }

    /// Return the GraphQL introspection `__TypeKind` string name.
    pub const fn kind_name(&self) -> &'static str {
        match self {
            Self::Scalar(_) => "SCALAR",
            Self::Object(_) => "OBJECT",
            Self::Interface(_) => "INTERFACE",
            Self::Union(_) => "UNION",
            Self::Enum(_) => "ENUM",
            Self::InputObject(_) => "INPUT_OBJECT",
        }
    }

    /// Return `true` if this is a valid GraphQL input type (`Scalar`, `Enum`, `InputObject`).
    #[inline]
    pub const fn is_input_type(&self) -> bool {
        matches!(self, Self::Scalar(_) | Self::Enum(_) | Self::InputObject(_))
    }

    /// Return `true` if this is a valid GraphQL output type (Scalar, Object, Interface, Union, Enum).
    #[inline]
    pub const fn is_output_type(&self) -> bool {
        !matches!(self, Self::InputObject(_))
    }

    /// Return `true` if this is a leaf type (Scalar or Enum).
    #[inline]
    pub const fn is_leaf_type(&self) -> bool {
        matches!(self, Self::Scalar(_) | Self::Enum(_))
    }

    /// Return `true` if this is a composite type (Object, Interface, or Union).
    #[inline]
    pub const fn is_composite_type(&self) -> bool {
        matches!(self, Self::Object(_) | Self::Interface(_) | Self::Union(_))
    }

    /// Return `true` if this is an abstract type (Interface or Union).
    #[inline]
    pub const fn is_abstract_type(&self) -> bool {
        matches!(self, Self::Interface(_) | Self::Union(_))
    }

    /// Return the inner [`ObjectType`] if this is an object type.
    pub const fn as_object(&self) -> Option<&ObjectType> {
        match self {
            Self::Object(o) => Some(o),
            _ => None,
        }
    }

    /// Return the inner [`InterfaceType`] if this is an interface type.
    pub const fn as_interface(&self) -> Option<&InterfaceType> {
        match self {
            Self::Interface(i) => Some(i),
            _ => None,
        }
    }

    /// Return the inner [`UnionType`] if this is a union type.
    pub const fn as_union(&self) -> Option<&UnionType> {
        match self {
            Self::Union(u) => Some(u),
            _ => None,
        }
    }

    /// Return the inner [`EnumType`] if this is an enum type.
    pub const fn as_enum(&self) -> Option<&EnumType> {
        match self {
            Self::Enum(e) => Some(e),
            _ => None,
        }
    }

    /// Return the inner [`InputObjectType`] if this is an input object type.
    pub const fn as_input_object(&self) -> Option<&InputObjectType> {
        match self {
            Self::InputObject(i) => Some(i),
            _ => None,
        }
    }

    /// Return the inner [`ScalarType`] if this is a scalar type.
    pub const fn as_scalar(&self) -> Option<&ScalarType> {
        match self {
            Self::Scalar(s) => Some(s),
            _ => None,
        }
    }

    /// Return the field map if this type has output fields (`Object` or `Interface`).
    pub const fn fields(&self) -> Option<&OrderedMap<String, FieldDef>> {
        match self {
            Self::Object(o) => Some(&o.fields),
            Self::Interface(i) => Some(&i.fields),
            _ => None,
        }
    }

    /// Return all directives applied to this type definition.
    #[inline]
    pub fn directives(&self) -> &[AppliedDirective] {
        match self {
            Self::Scalar(t) => &t.directives,
            Self::Object(t) => &t.directives,
            Self::Interface(t) => &t.directives,
            Self::Union(t) => &t.directives,
            Self::Enum(t) => &t.directives,
            Self::InputObject(t) => &t.directives,
        }
    }
}

/// Generate [`AppliedDirective`] lookup helpers on schema definition types.
macro_rules! impl_directive_helpers {
    ($ty:ty, |$self:ident| $slice:expr) => {
        impl $ty {
            /// Return the first applied directive with the given name (without `@`).
            #[inline]
            pub fn directive(&self, name: &str) -> Option<&AppliedDirective> {
                let $self = self;
                $slice.iter().find(|d| d.name == name)
            }

            /// Return an iterator over all applied directives with the given name
            /// (without `@`), in declaration order.
            #[inline]
            pub fn directives_named<'a>(
                &'a self,
                name: &str,
            ) -> impl Iterator<Item = &'a AppliedDirective> {
                let $self = self;
                $slice.iter().filter(move |d| d.name == name)
            }

            /// Return `true` if any applied directive has the given name (without `@`).
            #[inline]
            pub fn has_directive(&self, name: &str) -> bool {
                self.directive(name).is_some()
            }

            /// Return `true` if any applied `@tag(name: ...)` directive matches `tag`.
            #[inline]
            pub fn has_tag(&self, tag: &str) -> bool {
                self.directives_named("tag")
                    .any(|d| d.arg_str("name") == Some(tag))
            }
        }
    };
}

impl_directive_helpers!(ScalarType, |s| s.directives);
impl_directive_helpers!(ObjectType, |s| s.directives);
impl_directive_helpers!(InterfaceType, |s| s.directives);
impl_directive_helpers!(UnionType, |s| s.directives);
impl_directive_helpers!(EnumType, |s| s.directives);
impl_directive_helpers!(EnumValueDef, |s| s.directives);
impl_directive_helpers!(InputObjectType, |s| s.directives);
impl_directive_helpers!(FieldDef, |s| s.directives);
impl_directive_helpers!(InputValueDef, |s| s.directives);
impl_directive_helpers!(DirectiveDef, |s| s.directives);
impl_directive_helpers!(TypeDef, |s| s.directives());

/// How a group of directives was applied to an [`ObjectType`] or
/// [`InterfaceType`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DirectiveScope {
    /// Applied on the base `type Name @...` or `interface Name @...`
    /// definition.
    Base,
    /// Applied on a fieldless `extend type Name @...` or
    /// `extend interface Name @...` extension (declaring no fields), so the
    /// directive applies to the type as a whole.
    TypeExtension,
    /// Applied on a field-bearing `extend type Name @... { ... }` or
    /// `extend interface Name @... { ... }` extension; its directives are
    /// scoped to the fields (and co-declared directives such as `@key`) in
    /// that extension block rather than leaking onto the base definition or
    /// sibling extensions.
    FieldExtension,
}

/// One contiguous range inside a type's `directives` `Vec` belonging to either
/// the base definition or a single `extend type` / `extend interface` block.
#[derive(Debug, Clone)]
pub(crate) struct DirectiveBlock {
    pub(crate) range: std::ops::Range<usize>,
    pub(crate) scope: DirectiveScope,
}

/// Directive provenance for an [`ObjectType`] or [`InterfaceType`] that has
/// at least one `extend type` / `extend interface` block carrying directives.
#[derive(Debug, Clone)]
pub(crate) struct TypeDirectiveProvenance {
    /// Non-empty directive blocks in declaration order.
    pub(crate) blocks: Vec<DirectiveBlock>,
    /// Maps each field introduced by a directive-carrying, field-bearing
    /// extension to its index in `blocks`.
    pub(crate) field_blocks: OrderedMap<String, usize>,
}

enum DirectiveBlocksIter<'a> {
    Single(Option<(DirectiveScope, &'a [AppliedDirective])>),
    Provenance {
        directives: &'a [AppliedDirective],
        blocks: std::slice::Iter<'a, DirectiveBlock>,
    },
}

impl<'a> Iterator for DirectiveBlocksIter<'a> {
    type Item = (DirectiveScope, &'a [AppliedDirective]);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Single(slot) => slot.take(),
            Self::Provenance { directives, blocks } => {
                let block = blocks.next()?;
                Some((block.scope, &directives[block.range.clone()]))
            }
        }
    }
}

/// A validated, executable GraphQL schema.
#[derive(Debug, Clone)]
pub struct Schema {
    /// Optional schema description.
    pub(crate) description: Option<String>,
    /// Root query object type name.
    pub(crate) query_type: String,
    /// Optional root mutation object type name.
    pub(crate) mutation_type: Option<String>,
    /// Optional root subscription object type name.
    pub(crate) subscription_type: Option<String>,
    /// All named types (including built-in scalars and introspection types).
    pub(crate) types: OrderedMap<String, TypeDef>,
    /// All directives (including built-in directives).
    pub(crate) directives: OrderedMap<String, DirectiveDef>,
    /// Directives applied directly to the `schema` definition.
    pub(crate) applied_directives: Vec<AppliedDirective>,
    /// Precomputed map from abstract type (Interface or Union) -> concrete Object type names.
    pub(crate) implementations_objects: OrderedMap<String, Vec<String>>,
    /// Precomputed map from interface -> implementing interface names.
    pub(crate) implementations_interfaces: OrderedMap<String, Vec<String>>,
    /// Precomputed fast membership set for abstract types with > 12 possible types.
    pub(crate) possible_type_sets: OrderedMap<String, OrderedMap<String, ()>>,
    /// Directive provenance for object and interface types extended by at least
    /// one directive-carrying `extend type` / `extend interface` block.
    pub(crate) type_directive_provenance: OrderedMap<String, TypeDirectiveProvenance>,
    /// Attached field & type resolvers.
    pub(crate) resolvers: ResolverRegistry,
    /// `true` when the schema declares the built-in `@defer` and `@stream`
    /// directives ([`SchemaBuilder::incremental_delivery`](crate::SchemaBuilder::incremental_delivery)).
    pub(crate) incremental_delivery: bool,
    /// Bitmask over [`BUILTIN_SCALARS`] indicating which built-in scalars are
    /// referenced anywhere in the schema (fields, arguments, input fields,
    /// directive arguments, or introspection types). Unreferenced built-in
    /// scalars stay in `self.types` for validation/coercion (e.g. variables in
    /// custom scalar literals), while introspection omits them per spec §3.5.
    pub(crate) referenced_builtin_scalars: u8,
}

impl Schema {
    /// Build and validate a [`Schema`] from a GraphQL SDL string.
    pub fn from_sdl(sdl: &str) -> Result<Self, crate::error::SchemaError> {
        crate::schema_builder::build_schema_from_sdl(sdl)
    }

    /// Build and validate a [`Schema`] from a parsed [`ast::Document`].
    pub fn from_ast(document: &ast::Document) -> Result<Self, crate::error::SchemaError> {
        crate::schema_builder::build_schema_from_ast(document)
    }

    /// Start a programmatic [`crate::SchemaBuilder`].
    pub fn builder() -> crate::schema_builder::SchemaBuilder {
        crate::schema_builder::SchemaBuilder::new()
    }

    /// Optional schema description.
    pub fn description(&self) -> Option<&str> {
        self.description.as_deref()
    }

    /// Root query object type name.
    pub fn query_type_name(&self) -> &str {
        &self.query_type
    }

    /// Root query [`ObjectType`].
    pub fn query_type(&self) -> &ObjectType {
        self.types
            .get(&self.query_type)
            .and_then(TypeDef::as_object)
            .expect("validated schema always has a query object type")
    }

    /// Optional root mutation object type name.
    pub fn mutation_type_name(&self) -> Option<&str> {
        self.mutation_type.as_deref()
    }

    /// Optional root mutation [`ObjectType`].
    pub fn mutation_type(&self) -> Option<&ObjectType> {
        self.mutation_type
            .as_deref()
            .and_then(|name| self.types.get(name))
            .and_then(TypeDef::as_object)
    }

    /// Optional root subscription object type name.
    pub fn subscription_type_name(&self) -> Option<&str> {
        self.subscription_type.as_deref()
    }

    /// Optional root subscription [`ObjectType`].
    pub fn subscription_type(&self) -> Option<&ObjectType> {
        self.subscription_type
            .as_deref()
            .and_then(|name| self.types.get(name))
            .and_then(TypeDef::as_object)
    }

    /// Return the root [`ObjectType`] for the given [`ast::OperationType`].
    pub fn root_type(&self, op: ast::OperationType) -> Option<&ObjectType> {
        match op {
            ast::OperationType::Query => Some(self.query_type()),
            ast::OperationType::Mutation => self.mutation_type(),
            ast::OperationType::Subscription => self.subscription_type(),
        }
    }

    /// Return the root [`TypeDef`] for the given [`ast::OperationType`].
    #[inline]
    pub(crate) fn root_type_def(&self, op: ast::OperationType) -> Option<&TypeDef> {
        let name = match op {
            ast::OperationType::Query => self.query_type.as_str(),
            ast::OperationType::Mutation => self.mutation_type.as_deref()?,
            ast::OperationType::Subscription => self.subscription_type.as_deref()?,
        };
        self.types
            .get(name)
            .filter(|td| matches!(td, TypeDef::Object(_)))
    }

    /// Look up any named type in the schema (including built-ins and introspection types).
    #[inline]
    pub fn type_def(&self, name: &str) -> Option<&TypeDef> {
        self.types.get_str(name)
    }

    /// Look up a named type visible to GraphQL introspection (`__type(name:)`).
    ///
    /// Omits built-in scalars that are not referenced anywhere in the schema
    /// (GraphQL spec §3.5).
    #[inline]
    pub(crate) fn introspectable_type_def(&self, name: &str) -> Option<&TypeDef> {
        if self.referenced_builtin_scalars != ALL_BUILTIN_SCALARS_MASK
            && let Some(bit) = builtin_scalar_bit(name)
            && (self.referenced_builtin_scalars & bit) == 0
        {
            return None;
        }
        self.type_def(name)
    }

    /// Return `true` if `td` should appear in `__Schema.types`.
    #[inline]
    pub(crate) fn is_type_visible_to_introspection(&self, td: &TypeDef) -> bool {
        if self.referenced_builtin_scalars == ALL_BUILTIN_SCALARS_MASK {
            return true;
        }
        match td {
            TypeDef::Scalar(s) => match builtin_scalar_bit(&s.name) {
                Some(bit) => (self.referenced_builtin_scalars & bit) != 0,
                None => true,
            },
            _ => true,
        }
    }

    /// Exact number of types visible to `__Schema.types` (precomputed at schema build).
    #[inline]
    pub(crate) fn introspectable_type_count(&self) -> usize {
        let referenced = usize::try_from(self.referenced_builtin_scalars.count_ones()).unwrap_or(0);
        let hidden = BUILTIN_SCALARS.len().saturating_sub(referenced);
        self.types.len().saturating_sub(hidden)
    }

    /// Look up a named type together with its stable index in `self.types`.
    #[inline]
    pub(crate) fn get_type_indexed(&self, name: &str) -> Option<(u32, &TypeDef)> {
        let (idx, td) = self.types.get_full(name)?;
        Some((u32::try_from(idx).ok()?, td))
    }

    /// Access a [`TypeDef`] directly by its index from [`Schema::get_type_indexed`].
    #[inline]
    pub(crate) fn type_at(&self, idx: u32) -> &TypeDef {
        &self.types.as_slice()[idx as usize].1
    }

    /// Access an [`ObjectType`] directly by its index from [`Schema::get_type_indexed`].
    #[inline]
    pub(crate) fn object_at(&self, idx: u32) -> &ObjectType {
        match self.type_at(idx) {
            TypeDef::Object(obj) => obj,
            _ => unreachable!("compiled plan type_idx always points at an ObjectType"),
        }
    }

    /// All named types in the schema in declaration order.
    pub fn types(&self) -> &OrderedMap<String, TypeDef> {
        &self.types
    }

    /// Look up a directive definition by name.
    #[inline]
    pub fn directive(&self, name: &str) -> Option<&DirectiveDef> {
        self.directives.get_str(name)
    }

    /// All directive definitions in the schema.
    pub fn directives(&self) -> &OrderedMap<String, DirectiveDef> {
        &self.directives
    }

    /// `true` when the schema supports incremental delivery: it declares the
    /// built-in `@defer` and `@stream` directives (opted in with
    /// [`SchemaBuilder::incremental_delivery`](crate::SchemaBuilder::incremental_delivery)),
    /// so documents may use them and [`crate::execute_incremental`] delivers
    /// deferred fragments and streamed list items as separate payloads.
    ///
    /// ```
    /// use artemis_core::SchemaBuilder;
    ///
    /// let plain = SchemaBuilder::new().add_sdl("type Query { a: Int }").build().unwrap();
    /// assert!(!plain.supports_incremental_delivery());
    /// assert!(plain.directive("defer").is_none());
    ///
    /// let incremental = SchemaBuilder::new()
    ///     .add_sdl("type Query { a: Int }")
    ///     .incremental_delivery(true)
    ///     .build()
    ///     .unwrap();
    /// assert!(incremental.supports_incremental_delivery());
    /// assert!(incremental.directive("stream").is_some());
    /// ```
    #[inline]
    pub const fn supports_incremental_delivery(&self) -> bool {
        self.incremental_delivery
    }

    /// Directives applied directly to the `schema` definition.
    pub fn applied_directives(&self) -> &[AppliedDirective] {
        &self.applied_directives
    }

    /// Return the first directive with the given name (without `@`) applied
    /// directly to the `schema` definition or a `schema` extension.
    #[inline]
    pub fn applied_directive(&self, name: &str) -> Option<&AppliedDirective> {
        self.applied_directives.iter().find(|d| d.name == name)
    }

    /// Return an iterator over all directives with the given name (without `@`)
    /// applied directly to the `schema` definition or `schema` extensions, in
    /// declaration order.
    #[inline]
    pub fn applied_directives_named<'a>(
        &'a self,
        name: &str,
    ) -> impl Iterator<Item = &'a AppliedDirective> {
        self.applied_directives
            .iter()
            .filter(move |d| d.name == name)
    }

    /// Return `true` if any directive with the given name (without `@`) is
    /// applied directly to the `schema` definition or a `schema` extension.
    #[inline]
    pub fn has_applied_directive(&self, name: &str) -> bool {
        self.applied_directive(name).is_some()
    }

    /// Return an iterator over the directive blocks applied to `type_name`,
    /// grouped by their originating [`DirectiveScope`] in declaration order.
    ///
    /// - For a type with no directive-carrying `extend type` / `extend interface`
    ///   blocks (or for non-object/non-interface types), this yields at most one
    ///   [`DirectiveScope::Base`] block containing all of the type's directives.
    /// - For an object or interface type extended with directive-carrying
    ///   extensions, this yields separate blocks for the base definition, each
    ///   fieldless extension ([`DirectiveScope::TypeExtension`]), and each
    ///   field-bearing extension ([`DirectiveScope::FieldExtension`]).
    /// - Returns an empty iterator if `type_name` does not exist or carries no
    ///   directives.
    #[inline]
    pub fn type_directive_blocks<'a>(
        &'a self,
        type_name: &str,
    ) -> impl Iterator<Item = (DirectiveScope, &'a [AppliedDirective])> + use<'a> {
        let Some(td) = self.types.get_str(type_name) else {
            return DirectiveBlocksIter::Single(None);
        };
        let directives = td.directives();
        if let Some(prov) = self.type_directive_provenance.get_str(type_name) {
            DirectiveBlocksIter::Provenance {
                directives,
                blocks: prov.blocks.iter(),
            }
        } else if directives.is_empty() {
            DirectiveBlocksIter::Single(None)
        } else {
            DirectiveBlocksIter::Single(Some((DirectiveScope::Base, directives)))
        }
    }

    /// Return an iterator over the directives that apply to `type_name` as a
    /// whole: directives from its base `TypeDefinition` plus any fieldless
    /// `extend type` / `extend interface` blocks (and all directives for
    /// non-object/non-interface types).
    ///
    /// Directives declared on a field-bearing `extend type Name @... { ... }`
    /// or `extend interface Name @... { ... }` block are excluded so they stay
    /// scoped to the fields in that extension (see
    /// [`Schema::field_extension_directives`]).
    #[inline]
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn type_wide_directives<'a>(
        &'a self,
        type_name: &str,
    ) -> impl Iterator<Item = &'a AppliedDirective> + use<'a> {
        self.type_directive_blocks(type_name)
            .filter(|(scope, _)| match scope {
                DirectiveScope::Base | DirectiveScope::TypeExtension => true,
                DirectiveScope::FieldExtension => false,
            })
            .flat_map(|(_, dirs)| dirs.iter())
    }

    /// Return the directives declared on the `extend type` / `extend interface`
    /// block that introduced `type_name.field_name`, or an empty slice if the
    /// field came from the base type definition or an extension without
    /// directives.
    #[inline]
    pub fn field_extension_directives(
        &self,
        type_name: &str,
        field_name: &str,
    ) -> &[AppliedDirective] {
        let Some(td) = self.types.get_str(type_name) else {
            return &[];
        };
        let Some(prov) = self.type_directive_provenance.get_str(type_name) else {
            return &[];
        };
        let Some(&block_idx) = prov.field_blocks.get_str(field_name) else {
            return &[];
        };
        let range = prov.blocks[block_idx].range.clone();
        &td.directives()[range]
    }

    /// Look up an [`ObjectType`] by name.
    ///
    /// Returns `None` if no type with `name` exists or if it is not an object type.
    #[inline]
    pub fn object_type(&self, name: &str) -> Option<&ObjectType> {
        self.type_def(name).and_then(TypeDef::as_object)
    }

    /// Look up an [`InterfaceType`] by name.
    ///
    /// Returns `None` if no type with `name` exists or if it is not an interface type.
    #[inline]
    pub fn interface_type(&self, name: &str) -> Option<&InterfaceType> {
        self.type_def(name).and_then(TypeDef::as_interface)
    }

    /// Look up a [`UnionType`] by name.
    ///
    /// Returns `None` if no type with `name` exists or if it is not a union type.
    #[inline]
    pub fn union_type(&self, name: &str) -> Option<&UnionType> {
        self.type_def(name).and_then(TypeDef::as_union)
    }

    /// Return an iterator over all concrete [`ObjectType`]s implementing the
    /// named interface, in declaration order.
    ///
    /// Returns an empty iterator if `interface_name` does not exist or is not an
    /// [`InterfaceType`] (for example, if it is a union or object type).
    #[inline]
    pub fn implementors_of<'a>(
        &'a self,
        interface_name: &str,
    ) -> impl Iterator<Item = &'a ObjectType> + use<'a> {
        let names = if self.interface_type(interface_name).is_some() {
            self.possible_types(interface_name)
        } else {
            &[]
        };
        names.iter().filter_map(|name| self.object_type(name))
    }

    /// Return an iterator over all concrete [`ObjectType`]s belonging to
    /// `abstract_type` (either an interface or a union), in declaration order.
    ///
    /// Returns an empty iterator if `abstract_type` does not exist, is not an
    /// abstract type, or has no concrete object types.
    #[inline]
    pub fn possible_object_types<'a>(
        &'a self,
        abstract_type: &str,
    ) -> impl Iterator<Item = &'a ObjectType> + use<'a> {
        self.possible_types(abstract_type)
            .iter()
            .filter_map(|name| self.object_type(name))
    }

    /// Return an iterator over all user-defined [`ObjectType`]s in declaration
    /// order, excluding GraphQL introspection (`__*`) types.
    ///
    /// Note that [`Schema::types`] includes built-in introspection types.
    #[inline]
    pub fn object_types(&self) -> impl Iterator<Item = &ObjectType> {
        self.types
            .values()
            .filter_map(TypeDef::as_object)
            .filter(|o| !o.name.starts_with("__"))
    }

    /// Return an iterator over all [`InterfaceType`]s in declaration order.
    #[inline]
    pub fn interface_types(&self) -> impl Iterator<Item = &InterfaceType> {
        self.types.values().filter_map(TypeDef::as_interface)
    }

    /// Return an iterator over all [`UnionType`]s in declaration order.
    #[inline]
    pub fn union_types(&self) -> impl Iterator<Item = &UnionType> {
        self.types.values().filter_map(TypeDef::as_union)
    }

    /// Return an iterator over all user-defined [`EnumType`]s in declaration
    /// order, excluding GraphQL introspection (`__*`) enums.
    ///
    /// Note that [`Schema::types`] includes built-in introspection types.
    #[inline]
    pub fn enum_types(&self) -> impl Iterator<Item = &EnumType> {
        self.types
            .values()
            .filter_map(TypeDef::as_enum)
            .filter(|e| !e.name.starts_with("__"))
    }

    /// Return an iterator over all [`InputObjectType`]s in declaration order.
    #[inline]
    pub fn input_object_types(&self) -> impl Iterator<Item = &InputObjectType> {
        self.types.values().filter_map(TypeDef::as_input_object)
    }

    /// Return an iterator over all [`ScalarType`]s in declaration order
    /// (including built-in GraphQL scalars).
    #[inline]
    pub fn scalar_types(&self) -> impl Iterator<Item = &ScalarType> {
        self.types.values().filter_map(TypeDef::as_scalar)
    }

    /// Access the schema's attached [`ResolverRegistry`].
    pub fn resolvers(&self) -> &ResolverRegistry {
        &self.resolvers
    }

    /// Mutably access the schema's attached [`ResolverRegistry`].
    pub fn resolvers_mut(&mut self) -> &mut ResolverRegistry {
        &mut self.resolvers
    }

    /// Return a new schema with the provided [`ResolverRegistry`] attached.
    pub fn with_resolvers(mut self, resolvers: ResolverRegistry) -> Self {
        self.resolvers = resolvers;
        self
    }

    /// Return all concrete [`ObjectType`] names that implement/belong to `abstract_type`.
    pub fn possible_types(&self, abstract_type: &str) -> &[String] {
        self.implementations_objects
            .get_str(abstract_type)
            .map_or(&[], Vec::as_slice)
    }

    /// Return all interface names that implement `interface_name`.
    pub fn implementing_interfaces(&self, interface_name: &str) -> &[String] {
        self.implementations_interfaces
            .get_str(interface_name)
            .map_or(&[], Vec::as_slice)
    }

    /// Return `true` if `concrete_type` is a possible concrete object type of `abstract_type`.
    pub fn is_possible_type(&self, abstract_type: &str, concrete_type: &str) -> bool {
        if let Some(set) = self.possible_type_sets.get_str(abstract_type) {
            return set.contains_key(concrete_type);
        }
        self.possible_types(abstract_type)
            .iter()
            .any(|t| t == concrete_type)
    }

    /// Return `true` if `maybe_subtype` is equal to or a GraphQL subtype of `super_type`
    /// (GraphQL spec `IsTypeSubTypeOf`).
    pub fn is_subtype(&self, maybe_subtype: &TypeRef, super_type: &TypeRef) -> bool {
        if maybe_subtype == super_type {
            return true;
        }
        match (maybe_subtype, super_type) {
            (TypeRef::NonNull(sub_inner), TypeRef::NonNull(base_inner))
            | (TypeRef::List(sub_inner), TypeRef::List(base_inner)) => {
                self.is_subtype(sub_inner, base_inner)
            }
            (TypeRef::NonNull(sub_inner), base) => self.is_subtype(sub_inner, base),
            (TypeRef::Named(sub_name), TypeRef::Named(base_name)) => {
                if sub_name == base_name {
                    return true;
                }
                match self.type_def(base_name) {
                    Some(TypeDef::Union(_)) => self.is_possible_type(base_name, sub_name),
                    Some(TypeDef::Interface(_)) => match self.type_def(sub_name) {
                        Some(TypeDef::Object(obj)) => obj.interfaces.iter().any(|i| i == base_name),
                        Some(TypeDef::Interface(iface)) => {
                            iface.interfaces.iter().any(|i| i == base_name)
                        }
                        _ => false,
                    },
                    _ => false,
                }
            }
            _ => false,
        }
    }

    /// Return `true` if two composite named types share at least one possible
    /// concrete object type (`DoTypesOverlap` in the GraphQL spec).
    pub fn types_overlap(&self, type_a: &str, type_b: &str) -> bool {
        if type_a == type_b {
            return true;
        }
        let (Some(a), Some(b)) = (self.type_def(type_a), self.type_def(type_b)) else {
            return false;
        };
        self.do_type_defs_overlap(a, b)
    }

    /// Fast variant of [`Schema::types_overlap`] when callers already hold `&TypeDef`.
    #[inline]
    pub(crate) fn do_type_defs_overlap(&self, a: &TypeDef, b: &TypeDef) -> bool {
        let type_a = a.name();
        let type_b = b.name();
        if type_a == type_b {
            return true;
        }
        match (a.is_abstract_type(), b.is_abstract_type()) {
            (true, true) => {
                let left = self.possible_types(type_a);
                let right = self.possible_types(type_b);
                if left.len() <= right.len() {
                    left.iter()
                        .any(|concrete| self.is_possible_type(type_b, concrete))
                } else {
                    right
                        .iter()
                        .any(|concrete| self.is_possible_type(type_a, concrete))
                }
            }
            (true, false) => self.is_possible_type(type_a, type_b),
            (false, true) => self.is_possible_type(type_b, type_a),
            (false, false) => false,
        }
    }

    /// Return `true` if `ty` resolves to an input type in this schema.
    pub fn is_input_type(&self, ty: &TypeRef) -> bool {
        self.type_def(ty.type_name())
            .is_some_and(TypeDef::is_input_type)
    }

    /// Return `true` if `ty` resolves to an output type in this schema.
    pub fn is_output_type(&self, ty: &TypeRef) -> bool {
        self.type_def(ty.type_name())
            .is_some_and(TypeDef::is_output_type)
    }

    /// Look up a field definition on `parent_type`, including meta-fields
    /// (`__typename` on any composite type; `__schema` and `__type` on the query root).
    #[inline]
    pub fn field_def(&self, parent_type_name: &str, field_name: &str) -> Option<&FieldDef> {
        if field_name.starts_with("__") {
            if field_name == "__typename" {
                let parent = self.type_def(parent_type_name)?;
                return parent
                    .is_composite_type()
                    .then(crate::introspection::typename_field_def);
            }
            if parent_type_name == self.query_type {
                if field_name == "__schema" {
                    return Some(crate::introspection::schema_field_def());
                }
                if field_name == "__type" {
                    return Some(crate::introspection::type_field_def());
                }
            }
        }
        let parent = self.type_def(parent_type_name)?;
        parent.fields().and_then(|fields| fields.get(field_name))
    }

    /// Fast field definition lookup when the caller already holds `&TypeDef`,
    /// avoiding a redundant `self.type_def(parent_type_name)` lookup.
    #[inline]
    pub(crate) fn get_type_field_def<'a>(
        &'a self,
        parent_type: &'a TypeDef,
        field_name: &str,
    ) -> Option<&'a FieldDef> {
        if field_name.starts_with("__") {
            if field_name == "__typename" {
                return parent_type
                    .is_composite_type()
                    .then(crate::introspection::typename_field_def);
            }
            if parent_type.name() == self.query_type {
                if field_name == "__schema" {
                    return Some(crate::introspection::schema_field_def());
                }
                if field_name == "__type" {
                    return Some(crate::introspection::type_field_def());
                }
            }
        }
        parent_type
            .fields()
            .and_then(|fields| fields.get(field_name))
    }

    /// Fast field definition lookup when the caller already holds `&ObjectType`,
    /// avoiding a redundant `self.type_def(parent_type_name)` lookup.
    #[inline]
    pub(crate) fn get_object_field_def<'a>(
        &'a self,
        parent_type: &'a ObjectType,
        field_name: &str,
    ) -> Option<&'a FieldDef> {
        if field_name.starts_with("__") {
            if field_name == "__typename" {
                return Some(crate::introspection::typename_field_def());
            }
            if parent_type.name == self.query_type {
                if field_name == "__schema" {
                    return Some(crate::introspection::schema_field_def());
                }
                if field_name == "__type" {
                    return Some(crate::introspection::type_field_def());
                }
            }
        }
        parent_type.fields.get_str(field_name)
    }
}

/// Built-in GraphQL scalar type names.
pub const BUILTIN_SCALARS: [&str; 5] = ["Int", "Float", "String", "Boolean", "ID"];

/// Bitmask with all five built-in scalars marked as referenced.
pub(crate) const ALL_BUILTIN_SCALARS_MASK: u8 = 0b1_1111;

/// Return the bit in `Schema::referenced_builtin_scalars` for a built-in scalar name.
#[inline]
pub(crate) fn builtin_scalar_bit(name: &str) -> Option<u8> {
    match name {
        "Int" => Some(1 << 0),
        "Float" => Some(1 << 1),
        "String" => Some(1 << 2),
        "Boolean" => Some(1 << 3),
        "ID" => Some(1 << 4),
        _ => None,
    }
}

/// Return `true` if `name` is one of the five built-in GraphQL scalars.
#[inline]
pub fn is_builtin_scalar(name: &str) -> bool {
    BUILTIN_SCALARS.contains(&name)
}

/// Return `true` if `name` is one of the eight built-in introspection types.
#[inline]
pub fn is_introspection_type(name: &str) -> bool {
    matches!(
        name,
        "__Schema"
            | "__Type"
            | "__TypeKind"
            | "__Field"
            | "__InputValue"
            | "__EnumValue"
            | "__Directive"
            | "__DirectiveLocation"
    )
}

/// Build the five built-in GraphQL scalar type definitions.
pub(crate) fn builtin_scalar_defs() -> Vec<ScalarType> {
    vec![
        ScalarType {
            name: "Int".to_owned(),
            description: Some(
                "The `Int` scalar type represents non-fractional signed whole numeric values. Int can represent values between -(2^31) and 2^31 - 1.".to_owned(),
            ),
            specified_by_url: None,
            directives: Vec::new(),
            coercer: None,
        },
        ScalarType {
            name: "Float".to_owned(),
            description: Some(
                "The `Float` scalar type represents signed double-precision fractional values as specified by [IEEE 754](https://en.wikipedia.org/wiki/IEEE_floating_point).".to_owned(),
            ),
            specified_by_url: None,
            directives: Vec::new(),
            coercer: None,
        },
        ScalarType {
            name: "String".to_owned(),
            description: Some(
                "The `String` scalar type represents textual data, represented as UTF-8 character sequences. The String type is most often used by GraphQL to represent free-form human-readable text.".to_owned(),
            ),
            specified_by_url: None,
            directives: Vec::new(),
            coercer: None,
        },
        ScalarType {
            name: "Boolean".to_owned(),
            description: Some("The `Boolean` scalar type represents `true` or `false`.".to_owned()),
            specified_by_url: None,
            directives: Vec::new(),
            coercer: None,
        },
        ScalarType {
            name: "ID".to_owned(),
            description: Some(
                "The `ID` scalar type represents a unique identifier, often used to refetch an object or as key for a cache. The ID type appears in a JSON response as a String; however, it is not intended to be human-readable. When expected as an input type, any string (such as `\"4\"`) or integer (such as `4`) input value will be accepted as an ID.".to_owned(),
            ),
            specified_by_url: None,
            directives: Vec::new(),
            coercer: None,
        },
    ]
}

/// An `InputValueDef` for a built-in directive argument.
fn builtin_arg(
    name: &str,
    description: &str,
    ty: TypeRef,
    default: Option<(Value, ast::ValueKind)>,
) -> InputValueDef {
    let (default_value, default_value_ast) = match default {
        Some((value, kind)) => (
            Some(value),
            Some(ast::Value::new(kind, ast::Span::new(0, 0))),
        ),
        None => (None, None),
    };
    InputValueDef {
        name: name.to_owned(),
        description: Some(description.to_owned()),
        ty,
        default_value,
        default_value_ast,
        deprecation: None,
        directives: Vec::new(),
    }
}

/// Build the incremental delivery directive definitions (`@defer`,
/// `@stream`) as the incremental delivery proposal and graphql-js 17 declare
/// them:
///
/// ```graphql
/// directive @defer(if: Boolean! = true, label: String) on FRAGMENT_SPREAD | INLINE_FRAGMENT
/// directive @stream(initialCount: Int! = 0, if: Boolean! = true, label: String) on FIELD
/// ```
pub(crate) fn incremental_directive_defs() -> Vec<DirectiveDef> {
    use ast::DirectiveLocationKind as Loc;

    let if_true = || Some((Value::Boolean(true), ast::ValueKind::Boolean(true)));
    let mut defer_args = OrderedMap::with_capacity(2);
    defer_args.push_unique(
        "if".to_owned(),
        builtin_arg(
            "if",
            "Deferred when true or undefined.",
            TypeRef::non_null(TypeRef::named("Boolean")),
            if_true(),
        ),
    );
    defer_args.push_unique(
        "label".to_owned(),
        builtin_arg("label", "Unique name", TypeRef::named("String"), None),
    );

    let mut stream_args = OrderedMap::with_capacity(3);
    stream_args.push_unique(
        "initialCount".to_owned(),
        builtin_arg(
            "initialCount",
            "Number of items to return immediately",
            TypeRef::non_null(TypeRef::named("Int")),
            Some((Value::Int(0), ast::ValueKind::Int("0".into()))),
        ),
    );
    stream_args.push_unique(
        "if".to_owned(),
        builtin_arg(
            "if",
            "Stream when true or undefined.",
            TypeRef::non_null(TypeRef::named("Boolean")),
            if_true(),
        ),
    );
    stream_args.push_unique(
        "label".to_owned(),
        builtin_arg("label", "Unique name", TypeRef::named("String"), None),
    );

    vec![
        DirectiveDef {
            name: "defer".to_owned(),
            description: Some(
                "Directs the executor to defer this fragment when the `if` argument is true or undefined.".to_owned(),
            ),
            arguments: defer_args,
            is_repeatable: false,
            locations: vec![Loc::FragmentSpread, Loc::InlineFragment],
            deprecation: None,
            directives: Vec::new(),
        },
        DirectiveDef {
            name: "stream".to_owned(),
            description: Some(
                "Directs the executor to stream plural fields when the `if` argument is true or undefined.".to_owned(),
            ),
            arguments: stream_args,
            is_repeatable: false,
            locations: vec![Loc::Field],
            deprecation: None,
            directives: Vec::new(),
        },
    ]
}

/// Build the five built-in GraphQL directive definitions (`@include`, `@skip`,
/// `@deprecated`, `@specifiedBy`, `@oneOf`).
#[allow(clippy::too_many_lines)]
pub(crate) fn builtin_directive_defs() -> Vec<DirectiveDef> {
    use ast::DirectiveLocationKind as Loc;

    let mut include_args = OrderedMap::with_capacity(1);
    include_args.push_unique(
        "if".to_owned(),
        InputValueDef {
            name: "if".to_owned(),
            description: Some("Included when true.".to_owned()),
            ty: TypeRef::non_null(TypeRef::named("Boolean")),
            default_value: None,
            default_value_ast: None,
            deprecation: None,
            directives: Vec::new(),
        },
    );

    let mut skip_args = OrderedMap::with_capacity(1);
    skip_args.push_unique(
        "if".to_owned(),
        InputValueDef {
            name: "if".to_owned(),
            description: Some("Skipped when true.".to_owned()),
            ty: TypeRef::non_null(TypeRef::named("Boolean")),
            default_value: None,
            default_value_ast: None,
            deprecation: None,
            directives: Vec::new(),
        },
    );

    let mut deprecated_args = OrderedMap::with_capacity(1);
    deprecated_args.push_unique(
        "reason".to_owned(),
        InputValueDef {
            name: "reason".to_owned(),
            description: Some(
                "Explains why this element was deprecated, usually also including a suggestion for how to access supported similar data. Formatted using the Markdown syntax, as specified by [CommonMark](https://commonmark.org/).".to_owned(),
            ),
            ty: TypeRef::non_null(TypeRef::named("String")),
            default_value: Some(Value::String("No longer supported".to_owned())),
            default_value_ast: Some(ast::Value::new(
                ast::ValueKind::String(ast::StringValue::new(
                    "No longer supported",
                    false,
                    ast::Span::new(0, 0),
                )),
                ast::Span::new(0, 0),
            )),
            deprecation: None,
            directives: Vec::new(),
        },
    );

    let mut specified_by_args = OrderedMap::with_capacity(1);
    specified_by_args.push_unique(
        "url".to_owned(),
        InputValueDef {
            name: "url".to_owned(),
            description: Some("The URL that specifies the behavior of this scalar.".to_owned()),
            ty: TypeRef::non_null(TypeRef::named("String")),
            default_value: None,
            default_value_ast: None,
            deprecation: None,
            directives: Vec::new(),
        },
    );

    vec![
        DirectiveDef {
            name: "include".to_owned(),
            description: Some(
                "Directs the executor to include this field or fragment only when the `if` argument is true.".to_owned(),
            ),
            arguments: include_args,
            is_repeatable: false,
            locations: vec![Loc::Field, Loc::FragmentSpread, Loc::InlineFragment],
            deprecation: None,
            directives: Vec::new(),
        },
        DirectiveDef {
            name: "skip".to_owned(),
            description: Some(
                "Directs the executor to skip this field or fragment when the `if` argument is true.".to_owned(),
            ),
            arguments: skip_args,
            is_repeatable: false,
            locations: vec![Loc::Field, Loc::FragmentSpread, Loc::InlineFragment],
            deprecation: None,
            directives: Vec::new(),
        },
        DirectiveDef {
            name: "deprecated".to_owned(),
            description: Some(
                "Marks an element of a GraphQL schema as no longer supported.".to_owned(),
            ),
            arguments: deprecated_args,
            is_repeatable: false,
            locations: vec![
                Loc::FieldDefinition,
                Loc::ArgumentDefinition,
                Loc::InputFieldDefinition,
                Loc::EnumValue,
                Loc::DirectiveDefinition,
            ],
            deprecation: None,
            directives: Vec::new(),
        },
        DirectiveDef {
            name: "specifiedBy".to_owned(),
            description: Some("Exposes a URL that specifies the behavior of this scalar.".to_owned()),
            arguments: specified_by_args,
            is_repeatable: false,
            locations: vec![Loc::Scalar],
            deprecation: None,
            directives: Vec::new(),
        },
        DirectiveDef {
            name: "oneOf".to_owned(),
            description: Some(
                "Indicates exactly one field must be supplied and this field must not be `null`.".to_owned(),
            ),
            arguments: OrderedMap::new(),
            is_repeatable: false,
            locations: vec![Loc::InputObject],
            deprecation: None,
            directives: Vec::new(),
        },
    ]
}
