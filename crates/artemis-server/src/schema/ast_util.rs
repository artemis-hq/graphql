//! GraphQL type references, directive metadata, federation versions, and
//! helpers for building [`artemis_parser::ast`] nodes.

use crate::Value;
use artemis_parser::{
    self as ast, Argument, Directive, Name, Span, StringValue, Value as AstValue, ValueKind,
};

/// A GraphQL type reference (`T`, `T!`, `[T]`, `[T!]!`, ...).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeRef {
    /// A named type (`String`, `ID`, `Product`, ...).
    Named(String),
    /// A list wrapper (`[T]`).
    List(Box<Self>),
    /// A non-null wrapper (`T!`).
    NonNull(Box<Self>),
}

impl TypeRef {
    /// Create a nullable named type reference (`T`).
    pub fn named(name: impl Into<String>) -> Self {
        Self::Named(name.into())
    }

    /// Wrap a type reference in `!` unless it is already non-null.
    pub fn non_null(inner: Self) -> Self {
        match inner {
            Self::NonNull(_) => inner,
            other => Self::NonNull(Box::new(other)),
        }
    }

    /// Wrap a type reference in `[...]`.
    pub fn list(inner: Self) -> Self {
        Self::List(Box::new(inner))
    }

    /// Unwrap an outer `NonNull` layer, making the reference nullable.
    pub fn nullable(self) -> Self {
        match self {
            Self::NonNull(inner) => *inner,
            other => other,
        }
    }

    /// Convert into an [`artemis_parser::Type`] AST node.
    pub fn to_ast(&self) -> ast::Type {
        let span = Span::default();
        match self {
            Self::Named(n) => ast::Type::Named(Name::new(n.as_str(), span)),
            Self::List(inner) => ast::Type::List {
                inner: Box::new(inner.to_ast()),
                span,
            },
            Self::NonNull(inner) => ast::Type::non_null(inner.to_ast(), span),
        }
    }
}

/// Apollo Federation 2 specification version emitted in `@link`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FederationVersion {
    /// Federation v2.0
    V2_0,
    /// Federation v2.1
    V2_1,
    /// Federation v2.2
    V2_2,
    /// Federation v2.3 (default)
    #[default]
    V2_3,
    /// Federation v2.4
    V2_4,
    /// Federation v2.5
    V2_5,
    /// Federation v2.6
    V2_6,
    /// Federation v2.7
    V2_7,
    /// Federation v2.8
    V2_8,
    /// Federation v2.9
    V2_9,
    /// Federation v2.10
    V2_10,
}

impl FederationVersion {
    /// The canonical Apollo Federation specification URL for `@link`.
    pub const fn url(self) -> &'static str {
        match self {
            Self::V2_0 => "https://specs.apollo.dev/federation/v2.0",
            Self::V2_1 => "https://specs.apollo.dev/federation/v2.1",
            Self::V2_2 => "https://specs.apollo.dev/federation/v2.2",
            Self::V2_3 => "https://specs.apollo.dev/federation/v2.3",
            Self::V2_4 => "https://specs.apollo.dev/federation/v2.4",
            Self::V2_5 => "https://specs.apollo.dev/federation/v2.5",
            Self::V2_6 => "https://specs.apollo.dev/federation/v2.6",
            Self::V2_7 => "https://specs.apollo.dev/federation/v2.7",
            Self::V2_8 => "https://specs.apollo.dev/federation/v2.8",
            Self::V2_9 => "https://specs.apollo.dev/federation/v2.9",
            Self::V2_10 => "https://specs.apollo.dev/federation/v2.10",
        }
    }
}

/// A schema directive applied to a type, field, argument, input field, or enum value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectiveMeta {
    /// Directive name without the leading `@`.
    pub name: String,
    /// Directive arguments as `(name, AST constant value)` pairs.
    pub arguments: Vec<(String, AstValue)>,
    /// Whether this directive belongs to Apollo Federation 2 and should be
    /// imported in `extend schema @link(...)` automatically.
    pub federation_import: bool,
}

impl DirectiveMeta {
    /// Create a directive with no arguments.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            arguments: Vec::new(),
            federation_import: false,
        }
    }

    /// Add an argument to this directive.
    pub fn arg(mut self, name: impl Into<String>, value: AstValue) -> Self {
        self.arguments.push((name.into(), value));
        self
    }

    /// Add a string-valued argument to this directive.
    pub fn string_arg(self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.arg(name, ast_string(value.into()))
    }

    /// Add a boolean-valued argument to this directive.
    pub fn bool_arg(self, name: impl Into<String>, value: bool) -> Self {
        self.arg(
            name,
            AstValue::new(ValueKind::Boolean(value), Span::default()),
        )
    }

    /// Mark this directive as a Federation 2 directive so `@link(import: [...])`
    /// includes `@<name>` automatically.
    pub fn federation(mut self) -> Self {
        self.federation_import = true;
        self
    }

    /// `@deprecated` or `@deprecated(reason: "...")`.
    pub fn deprecated(reason: Option<impl Into<String>>) -> Self {
        let mut d = Self::new("deprecated");
        if let Some(r) = reason {
            let r = r.into();
            if !r.is_empty() {
                d = d.string_arg("reason", r);
            }
        }
        d
    }

    /// `@specifiedBy(url: "...")`.
    pub fn specified_by(url: impl Into<String>) -> Self {
        Self::new("specifiedBy").string_arg("url", url)
    }

    /// `@oneOf`.
    pub fn one_of() -> Self {
        Self::new("oneOf")
    }

    /// Apollo Federation `@key(fields: "...", resolvable: ...)`.
    pub fn key(fields: impl Into<String>, resolvable: Option<bool>) -> Self {
        let mut d = Self::new("key").string_arg("fields", fields).federation();
        if let Some(r) = resolvable {
            d = d.bool_arg("resolvable", r);
        }
        d
    }

    /// Apollo Federation `@shareable`.
    pub fn shareable() -> Self {
        Self::new("shareable").federation()
    }

    /// Apollo Federation `@external`.
    pub fn external() -> Self {
        Self::new("external").federation()
    }

    /// Apollo Federation `@requires(fields: "...")`.
    pub fn requires(fields: impl Into<String>) -> Self {
        Self::new("requires")
            .string_arg("fields", fields)
            .federation()
    }

    /// Apollo Federation `@provides(fields: "...")`.
    pub fn provides(fields: impl Into<String>) -> Self {
        Self::new("provides")
            .string_arg("fields", fields)
            .federation()
    }

    /// Apollo Federation `@override(from: "...", label: "...")`.
    pub fn override_from(from: impl Into<String>, label: Option<impl Into<String>>) -> Self {
        let mut d = Self::new("override").string_arg("from", from).federation();
        if let Some(l) = label {
            d = d.string_arg("label", l);
        }
        d
    }

    /// Apollo Federation `@inaccessible`.
    pub fn inaccessible() -> Self {
        Self::new("inaccessible").federation()
    }

    /// Apollo Federation `@tag(name: "...")`.
    pub fn tag(name: impl Into<String>) -> Self {
        Self::new("tag").string_arg("name", name).federation()
    }

    /// Apollo Federation `@interfaceObject`.
    pub fn interface_object() -> Self {
        Self::new("interfaceObject").federation()
    }

    /// Parse a raw SDL directive application such as `@auth(role: ADMIN)`.
    ///
    /// Panics if `sdl` is not a valid GraphQL directive application.
    pub fn parse_raw(sdl: &str) -> Self {
        let trimmed = sdl.trim();
        let with_at = if trimmed.starts_with('@') {
            trimmed.to_owned()
        } else {
            format!("@{trimmed}")
        };
        let snippet = format!("scalar _ArtemisDirectiveHost {with_at}");
        let doc = ast::parse_type_system(&snippet)
            .into_result()
            .unwrap_or_else(|errs| {
                panic!("invalid GraphQL directive `{sdl}`: {errs:?}");
            });
        let Some(ast::Definition::Type(ast::TypeDefinition::Scalar(s))) = doc.definitions.first()
        else {
            panic!("failed to parse directive `{sdl}`");
        };
        let Some(dir) = s.directives.first() else {
            panic!("no directive found in `{sdl}`");
        };
        Self {
            name: dir.name.as_str().to_owned(),
            arguments: dir
                .arguments
                .iter()
                .map(|a| (a.name.as_str().to_owned(), a.value.clone()))
                .collect(),
            federation_import: false,
        }
    }

    /// Convert to an [`artemis_parser::Directive`] AST node.
    pub fn to_ast(&self) -> Directive {
        let span = Span::default();
        Directive {
            name: Name::new(self.name.as_str(), span),
            arguments: self
                .arguments
                .iter()
                .map(|(k, v)| Argument {
                    name: Name::new(k.as_str(), span),
                    value: v.clone(),
                    span,
                })
                .collect(),
            span,
        }
    }

    pub(crate) fn into_ast(self) -> Directive {
        let span = Span::default();
        Directive {
            name: Name::new(self.name.as_str(), span),
            arguments: self
                .arguments
                .into_iter()
                .map(|(k, v)| Argument {
                    name: Name::new(k.as_str(), span),
                    value: v,
                    span,
                })
                .collect(),
            span,
        }
    }
}

/// Construct an [`artemis_parser::Name`] with an empty span.
pub(crate) fn ast_name(s: &str) -> Name {
    Name::new(s, Span::default())
}

/// Construct an [`artemis_parser::StringValue`] for a description, choosing
/// block-string formatting when the text spans multiple lines.
pub(crate) fn ast_description(desc: Option<&str>) -> Option<StringValue> {
    let text = desc?.trim();
    if text.is_empty() {
        return None;
    }
    Some(StringValue::new(text, text.contains('\n'), Span::default()))
}

/// Construct a GraphQL string literal [`AstValue`].
pub fn ast_string(value: impl Into<String>) -> AstValue {
    let s = value.into();
    ast_str(s.as_str())
}

/// Construct a GraphQL string literal [`AstValue`] directly from `&str`
/// without allocating an intermediate `String`.
#[inline]
pub fn ast_str(value: &str) -> AstValue {
    AstValue::new(
        ValueKind::String(StringValue::new(value, false, Span::default())),
        Span::default(),
    )
}

/// Construct a GraphQL boolean literal [`AstValue`] without parsing.
#[inline]
pub fn ast_bool(value: bool) -> AstValue {
    AstValue::new(ValueKind::Boolean(value), Span::default())
}

/// Construct a GraphQL integer literal [`AstValue`] from a valid base-10
/// representation without running the GraphQL parser.
#[inline]
pub fn ast_int(raw: &str) -> AstValue {
    AstValue::new(ValueKind::Int(raw.into()), Span::default())
}

/// Construct a GraphQL float literal [`AstValue`] from a valid GraphQL float
/// representation without running the GraphQL parser.
#[inline]
pub fn ast_float(raw: &str) -> AstValue {
    AstValue::new(ValueKind::Float(raw.into()), Span::default())
}

/// Direct-AST directive constructors emitted by macro-generated
/// `GraphQLType::register` implementations to construct [`ast::Directive`]
/// without intermediate `String` allocations.
#[doc(hidden)]
pub struct AstDirective;

#[allow(missing_docs)]
impl AstDirective {
    #[inline]
    fn no_args(name: &str) -> Directive {
        let span = Span::default();
        Directive {
            name: Name::new(name, span),
            arguments: Vec::new(),
            span,
        }
    }

    #[inline]
    fn one_str_arg(name: &str, arg_name: &str, arg_val: &str) -> Directive {
        let span = Span::default();
        Directive {
            name: Name::new(name, span),
            arguments: vec![Argument {
                name: Name::new(arg_name, span),
                value: ast_str(arg_val),
                span,
            }],
            span,
        }
    }

    #[inline]
    pub fn deprecated(reason: Option<&str>) -> Directive {
        match reason {
            Some(r) if !r.is_empty() => Self::one_str_arg("deprecated", "reason", r),
            _ => Self::no_args("deprecated"),
        }
    }

    #[inline]
    pub fn specified_by(url: &str) -> Directive {
        Self::one_str_arg("specifiedBy", "url", url)
    }

    #[inline]
    pub fn one_of() -> Directive {
        Self::no_args("oneOf")
    }

    #[inline]
    pub fn key(fields: &str, resolvable: Option<bool>) -> Directive {
        let span = Span::default();
        let arguments = if let Some(r) = resolvable {
            vec![
                Argument {
                    name: Name::new("fields", span),
                    value: ast_str(fields),
                    span,
                },
                Argument {
                    name: Name::new("resolvable", span),
                    value: ast_bool(r),
                    span,
                },
            ]
        } else {
            vec![Argument {
                name: Name::new("fields", span),
                value: ast_str(fields),
                span,
            }]
        };
        Directive {
            name: Name::new("key", span),
            arguments,
            span,
        }
    }

    #[inline]
    pub fn shareable() -> Directive {
        Self::no_args("shareable")
    }

    #[inline]
    pub fn external() -> Directive {
        Self::no_args("external")
    }

    #[inline]
    pub fn requires(fields: &str) -> Directive {
        Self::one_str_arg("requires", "fields", fields)
    }

    #[inline]
    pub fn provides(fields: &str) -> Directive {
        Self::one_str_arg("provides", "fields", fields)
    }

    #[inline]
    pub fn override_from(from: &str, label: Option<&str>) -> Directive {
        let span = Span::default();
        let arguments = if let Some(l) = label {
            vec![
                Argument {
                    name: Name::new("from", span),
                    value: ast_str(from),
                    span,
                },
                Argument {
                    name: Name::new("label", span),
                    value: ast_str(l),
                    span,
                },
            ]
        } else {
            vec![Argument {
                name: Name::new("from", span),
                value: ast_str(from),
                span,
            }]
        };
        Directive {
            name: Name::new("override", span),
            arguments,
            span,
        }
    }

    #[inline]
    pub fn inaccessible() -> Directive {
        Self::no_args("inaccessible")
    }

    #[inline]
    pub fn tag(name: &str) -> Directive {
        Self::one_str_arg("tag", "name", name)
    }

    #[inline]
    pub fn interface_object() -> Directive {
        Self::no_args("interfaceObject")
    }

    pub fn parse_raw(sdl: &str) -> Directive {
        let trimmed = sdl.trim();
        let snippet = if trimmed.starts_with('@') {
            format!("scalar _ArtemisDirectiveHost {trimmed}")
        } else {
            format!("scalar _ArtemisDirectiveHost @{trimmed}")
        };
        let doc = ast::parse_type_system(&snippet)
            .into_result()
            .unwrap_or_else(|errs| {
                panic!("invalid GraphQL directive `{sdl}`: {errs:?}");
            });
        let Some(ast::Definition::Type(ast::TypeDefinition::Scalar(mut s))) =
            doc.definitions.into_iter().next()
        else {
            panic!("failed to parse directive `{sdl}`");
        };
        let Some(dir) = s.directives.drain(..).next() else {
            panic!("no directive found in `{sdl}`");
        };
        dir
    }
}

/// Parse a GraphQL constant value literal string (e.g. `"10"`, `"\"abc\""`,
/// `"[1, 2]"`, `"ACTIVE"`) into an [`AstValue`].
///
/// Panics if `sdl` is not a valid GraphQL constant value.
pub fn parse_const_value(sdl: &str) -> AstValue {
    ast::parse_const_value(sdl)
        .unwrap_or_else(|errs| panic!("invalid GraphQL constant value `{sdl}`: {errs:?}"))
}

/// Convert a runtime [`Value`] into a constant [`AstValue`]
/// (used for default argument and input-field values).
pub fn value_to_ast(value: &Value) -> AstValue {
    let span = Span::default();
    let kind = match value {
        Value::Null => ValueKind::Null,
        Value::Boolean(b) => ValueKind::Boolean(*b),
        Value::Int(i) => ValueKind::Int(i.to_string().into()),
        Value::Float(f) => ValueKind::Float(f.to_string().into()),
        Value::String(s) => ValueKind::String(StringValue::new(s.as_str(), false, span)),
        Value::Enum(e) => ValueKind::Enum(Name::new(e.as_str(), span)),
        Value::List(items) => ValueKind::List(items.iter().map(value_to_ast).collect()),
        Value::Object(fields) => ValueKind::Object(
            fields
                .iter()
                .map(|(k, v)| ast::ObjectField {
                    name: Name::new(k.as_str(), span),
                    value: value_to_ast(v),
                    span,
                })
                .collect(),
        ),
        Value::Typed(obj) => ValueKind::Object(
            obj.to_value_object()
                .iter()
                .map(|(k, v)| ast::ObjectField {
                    name: Name::new(k.as_str(), span),
                    value: value_to_ast(v),
                    span,
                })
                .collect(),
        ),
    };
    AstValue::new(kind, span)
}
