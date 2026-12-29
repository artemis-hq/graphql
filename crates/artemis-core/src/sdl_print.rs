//! Canonical GraphQL Schema Definition Language (SDL) printing for [`Schema`].

use artemis_parser as ast;

use crate::types::{
    AppliedDirective, Deprecation, DirectiveDef, EnumType, EnumValueDef, FieldDef, InputObjectType,
    InputValueDef, InterfaceType, ObjectType, ScalarType, Schema, TypeDef, TypeRef, UnionType,
    is_builtin_scalar, is_introspection_type,
};
use crate::value::Value;

const SPAN: ast::Span = ast::Span::new(0, 0);

impl Schema {
    /// Render this schema as canonical, parseable GraphQL SDL.
    ///
    /// - Emits a `schema { ... }` block when the schema has a description,
    ///   applied schema directives, custom root operation type names, or a
    ///   non-root type named `Mutation` / `Subscription`.
    /// - Emits all user-defined directives (sorted lexicographically by name)
    ///   and all user-defined types (sorted lexicographically by name),
    ///   preserving descriptions, applied directives, default values,
    ///   interfaces, union members, enum values, and directive locations.
    /// - Excludes built-in GraphQL scalars (`Int`, `Float`, `String`,
    ///   `Boolean`, `ID`), built-in GraphQL directives (`@include`, `@skip`,
    ///   `@deprecated`, `@specifiedBy`, `@oneOf`, plus `@defer` and `@stream`
    ///   when [`Schema::supports_incremental_delivery`] is enabled), and
    ///   introspection (`__*`) types. If a built-in scalar or directive carries
    ///   applied schema extensions, those are preserved as `extend scalar` /
    ///   `extend directive` definitions.
    /// - Formatted via [`artemis_parser::print_document`] for deterministic,
    ///   canonical output suitable for snapshotting, schema hashing, or CLI
    ///   export.
    pub fn to_sdl(&self) -> String {
        let doc = self.to_sdl_document();
        ast::print_document(&doc)
    }

    /// Convert this schema into a canonical type-system [`ast::Document`].
    fn to_sdl_document(&self) -> ast::Document {
        let mut definitions = Vec::with_capacity(self.types.len() + self.directives.len() + 1);

        if needs_schema_def(self) {
            definitions.push(ast::Definition::Schema(schema_def_to_ast(self)));
        }

        // User-defined directives (sorted by name) and any extensions on built-in directives.
        let mut user_directives: Vec<&DirectiveDef> = Vec::new();
        let mut extended_builtin_directives: Vec<&DirectiveDef> = Vec::new();
        for dir in self.directives.values() {
            if is_builtin_directive(&dir.name, self.incremental_delivery) {
                if !dir.directives.is_empty() {
                    extended_builtin_directives.push(dir);
                }
            } else {
                user_directives.push(dir);
            }
        }
        user_directives.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        extended_builtin_directives.sort_unstable_by(|a, b| a.name.cmp(&b.name));

        for dir in user_directives {
            definitions.push(ast::Definition::Directive(directive_def_to_ast(dir)));
        }
        for dir in extended_builtin_directives {
            definitions.push(ast::Definition::DirectiveExtension(
                ast::DirectiveExtension {
                    name: ast::Name::new(dir.name.as_str(), SPAN),
                    directives: dir
                        .directives
                        .iter()
                        .map(applied_directive_to_ast)
                        .collect(),
                    span: SPAN,
                },
            ));
        }

        // User-defined types (sorted by name) and any extensions on built-in scalars.
        let mut user_types: Vec<&TypeDef> = Vec::new();
        let mut extended_builtin_scalars: Vec<&ScalarType> = Vec::new();
        for (name, td) in &self.types {
            if is_introspection_type(name) || name.starts_with("__") {
                continue;
            }
            if is_builtin_scalar(name) {
                if let TypeDef::Scalar(scalar) = td
                    && !scalar.directives.is_empty()
                {
                    extended_builtin_scalars.push(scalar);
                }
                continue;
            }
            user_types.push(td);
        }
        user_types.sort_unstable_by(|a, b| a.name().cmp(b.name()));
        extended_builtin_scalars.sort_unstable_by(|a, b| a.name.cmp(&b.name));

        for td in user_types {
            definitions.push(ast::Definition::Type(type_def_to_ast(td)));
        }
        for scalar in extended_builtin_scalars {
            definitions.push(ast::Definition::TypeExtension(ast::TypeExtension::Scalar(
                ast::ScalarTypeExtension {
                    name: ast::Name::new(scalar.name.as_str(), SPAN),
                    directives: scalar
                        .directives
                        .iter()
                        .map(applied_directive_to_ast)
                        .collect(),
                    span: SPAN,
                },
            )));
        }

        ast::Document {
            definitions,
            span: SPAN,
        }
    }
}

fn is_builtin_directive(name: &str, incremental_delivery: bool) -> bool {
    matches!(
        name,
        "include" | "skip" | "deprecated" | "specifiedBy" | "oneOf"
    ) || (incremental_delivery && matches!(name, "defer" | "stream"))
}

fn needs_schema_def(schema: &Schema) -> bool {
    let default_roots = schema.query_type == "Query"
        && match schema.mutation_type.as_deref() {
            Some("Mutation") => true,
            None => !schema.types.contains_key("Mutation"),
            Some(_) => false,
        }
        && match schema.subscription_type.as_deref() {
            Some("Subscription") => true,
            None => !schema.types.contains_key("Subscription"),
            Some(_) => false,
        };
    schema.description.is_some() || !schema.applied_directives.is_empty() || !default_roots
}

fn schema_def_to_ast(schema: &Schema) -> ast::SchemaDefinition {
    let mut root_operation_types = Vec::with_capacity(3);
    root_operation_types.push(ast::RootOperationTypeDefinition {
        operation_type: ast::OperationType::Query,
        type_name: ast::Name::new(schema.query_type.as_str(), SPAN),
        span: SPAN,
    });
    if let Some(mutation) = schema.mutation_type.as_deref() {
        root_operation_types.push(ast::RootOperationTypeDefinition {
            operation_type: ast::OperationType::Mutation,
            type_name: ast::Name::new(mutation, SPAN),
            span: SPAN,
        });
    }
    if let Some(subscription) = schema.subscription_type.as_deref() {
        root_operation_types.push(ast::RootOperationTypeDefinition {
            operation_type: ast::OperationType::Subscription,
            type_name: ast::Name::new(subscription, SPAN),
            span: SPAN,
        });
    }
    ast::SchemaDefinition {
        description: description_to_ast(schema.description.as_deref()),
        directives: schema
            .applied_directives
            .iter()
            .map(applied_directive_to_ast)
            .collect(),
        root_operation_types,
        span: SPAN,
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn type_def_to_ast(td: &TypeDef) -> ast::TypeDefinition {
    match td {
        TypeDef::Scalar(s) => ast::TypeDefinition::Scalar(scalar_to_ast(s)),
        TypeDef::Object(o) => ast::TypeDefinition::Object(object_to_ast(o)),
        TypeDef::Interface(i) => ast::TypeDefinition::Interface(interface_to_ast(i)),
        TypeDef::Union(u) => ast::TypeDefinition::Union(union_to_ast(u)),
        TypeDef::Enum(e) => ast::TypeDefinition::Enum(enum_to_ast(e)),
        TypeDef::InputObject(io) => ast::TypeDefinition::InputObject(input_object_to_ast(io)),
    }
}

fn scalar_to_ast(s: &ScalarType) -> ast::ScalarTypeDefinition {
    let mut directives: Vec<ast::Directive> =
        s.directives.iter().map(applied_directive_to_ast).collect();
    if let Some(url) = s.specified_by_url.as_deref()
        && !s.directives.iter().any(|d| d.name == "specifiedBy")
    {
        directives.push(ast::Directive {
            name: ast::Name::new("specifiedBy", SPAN),
            arguments: vec![ast::Argument {
                name: ast::Name::new("url", SPAN),
                value: ast::Value::new(
                    ast::ValueKind::String(ast::StringValue::new(url, false, SPAN)),
                    SPAN,
                ),
                span: SPAN,
            }],
            span: SPAN,
        });
    }
    ast::ScalarTypeDefinition {
        description: description_to_ast(s.description.as_deref()),
        name: ast::Name::new(s.name.as_str(), SPAN),
        directives,
        span: SPAN,
    }
}

fn object_to_ast(o: &ObjectType) -> ast::ObjectTypeDefinition {
    ast::ObjectTypeDefinition {
        description: description_to_ast(o.description.as_deref()),
        name: ast::Name::new(o.name.as_str(), SPAN),
        interfaces: o
            .interfaces
            .iter()
            .map(|n| ast::Name::new(n.as_str(), SPAN))
            .collect(),
        directives: o.directives.iter().map(applied_directive_to_ast).collect(),
        fields: o.fields.values().map(field_to_ast).collect(),
        span: SPAN,
    }
}

fn interface_to_ast(i: &InterfaceType) -> ast::InterfaceTypeDefinition {
    ast::InterfaceTypeDefinition {
        description: description_to_ast(i.description.as_deref()),
        name: ast::Name::new(i.name.as_str(), SPAN),
        interfaces: i
            .interfaces
            .iter()
            .map(|n| ast::Name::new(n.as_str(), SPAN))
            .collect(),
        directives: i.directives.iter().map(applied_directive_to_ast).collect(),
        fields: i.fields.values().map(field_to_ast).collect(),
        span: SPAN,
    }
}

fn union_to_ast(u: &UnionType) -> ast::UnionTypeDefinition {
    ast::UnionTypeDefinition {
        description: description_to_ast(u.description.as_deref()),
        name: ast::Name::new(u.name.as_str(), SPAN),
        directives: u.directives.iter().map(applied_directive_to_ast).collect(),
        member_types: u
            .possible_types
            .iter()
            .map(|n| ast::Name::new(n.as_str(), SPAN))
            .collect(),
        span: SPAN,
    }
}

fn enum_to_ast(e: &EnumType) -> ast::EnumTypeDefinition {
    ast::EnumTypeDefinition {
        description: description_to_ast(e.description.as_deref()),
        name: ast::Name::new(e.name.as_str(), SPAN),
        directives: e.directives.iter().map(applied_directive_to_ast).collect(),
        values: e.values.values().map(enum_value_to_ast).collect(),
        span: SPAN,
    }
}

fn enum_value_to_ast(v: &EnumValueDef) -> ast::EnumValueDefinition {
    ast::EnumValueDefinition {
        description: description_to_ast(v.description.as_deref()),
        name: ast::Name::new(v.name.as_str(), SPAN),
        directives: directives_with_deprecation(&v.directives, v.deprecation.as_ref()),
        span: SPAN,
    }
}

fn input_object_to_ast(io: &InputObjectType) -> ast::InputObjectTypeDefinition {
    let mut directives: Vec<ast::Directive> =
        io.directives.iter().map(applied_directive_to_ast).collect();
    if io.is_one_of && !io.directives.iter().any(|d| d.name == "oneOf") {
        directives.push(ast::Directive {
            name: ast::Name::new("oneOf", SPAN),
            arguments: Vec::new(),
            span: SPAN,
        });
    }
    ast::InputObjectTypeDefinition {
        description: description_to_ast(io.description.as_deref()),
        name: ast::Name::new(io.name.as_str(), SPAN),
        directives,
        fields: io.fields.values().map(input_value_to_ast).collect(),
        span: SPAN,
    }
}

fn field_to_ast(f: &FieldDef) -> ast::FieldDefinition {
    ast::FieldDefinition {
        description: description_to_ast(f.description.as_deref()),
        name: ast::Name::new(f.name.as_str(), SPAN),
        arguments: f.arguments.values().map(input_value_to_ast).collect(),
        ty: type_ref_to_ast(&f.ty),
        directives: directives_with_deprecation(&f.directives, f.deprecation.as_ref()),
        span: SPAN,
    }
}

fn input_value_to_ast(iv: &InputValueDef) -> ast::InputValueDefinition {
    let default_value = iv
        .default_value_ast
        .clone()
        .or_else(|| iv.default_value.as_ref().map(value_to_ast));
    ast::InputValueDefinition {
        description: description_to_ast(iv.description.as_deref()),
        name: ast::Name::new(iv.name.as_str(), SPAN),
        ty: type_ref_to_ast(&iv.ty),
        default_value,
        directives: directives_with_deprecation(&iv.directives, iv.deprecation.as_ref()),
        span: SPAN,
    }
}

fn directive_def_to_ast(d: &DirectiveDef) -> ast::DirectiveDefinition {
    ast::DirectiveDefinition {
        description: description_to_ast(d.description.as_deref()),
        name: ast::Name::new(d.name.as_str(), SPAN),
        arguments: d.arguments.values().map(input_value_to_ast).collect(),
        directives: directives_with_deprecation(&d.directives, d.deprecation.as_ref()),
        repeatable: d.is_repeatable,
        locations: d
            .locations
            .iter()
            .map(|&kind| ast::DirectiveLocation { kind, span: SPAN })
            .collect(),
        span: SPAN,
    }
}

fn directives_with_deprecation(
    directives: &[AppliedDirective],
    deprecation: Option<&Deprecation>,
) -> Vec<ast::Directive> {
    let mut out: Vec<ast::Directive> = directives.iter().map(applied_directive_to_ast).collect();
    if let Some(dep) = deprecation
        && !directives.iter().any(|d| d.name == "deprecated")
    {
        let mut arguments = Vec::new();
        if let Some(reason) = dep.reason.as_deref() {
            arguments.push(ast::Argument {
                name: ast::Name::new("reason", SPAN),
                value: ast::Value::new(
                    ast::ValueKind::String(ast::StringValue::new(reason, false, SPAN)),
                    SPAN,
                ),
                span: SPAN,
            });
        }
        out.push(ast::Directive {
            name: ast::Name::new("deprecated", SPAN),
            arguments,
            span: SPAN,
        });
    }
    out
}

fn applied_directive_to_ast(dir: &AppliedDirective) -> ast::Directive {
    ast::Directive {
        name: ast::Name::new(dir.name.as_str(), SPAN),
        arguments: dir
            .arguments
            .iter()
            .map(|(k, v)| ast::Argument {
                name: ast::Name::new(k.as_str(), SPAN),
                value: value_to_ast(v),
                span: SPAN,
            })
            .collect(),
        span: SPAN,
    }
}

fn description_to_ast(desc: Option<&str>) -> Option<ast::StringValue> {
    desc.map(|s| ast::StringValue::new(s, true, SPAN))
}

#[deny(clippy::wildcard_enum_match_arm)]
fn type_ref_to_ast(ty: &TypeRef) -> ast::Type {
    match ty {
        TypeRef::Named(name) => ast::Type::Named(ast::Name::new(name.as_str(), SPAN)),
        TypeRef::List(inner) => ast::Type::List {
            inner: Box::new(type_ref_to_ast(inner)),
            span: SPAN,
        },
        TypeRef::NonNull(inner) => ast::Type::non_null(type_ref_to_ast(inner), SPAN),
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn value_to_ast(value: &Value) -> ast::Value {
    let kind = match value {
        Value::Null => ast::ValueKind::Null,
        Value::Boolean(b) => ast::ValueKind::Boolean(*b),
        Value::Int(i) => ast::ValueKind::Int(i.to_string().into()),
        Value::Float(f) => {
            if f.is_finite() {
                let mut s = f.to_string();
                if !s.contains('.') && !s.contains('e') && !s.contains('E') {
                    s.push_str(".0");
                }
                ast::ValueKind::Float(s.into())
            } else {
                ast::ValueKind::Null
            }
        }
        Value::String(s) => ast::ValueKind::String(ast::StringValue::new(s.as_str(), false, SPAN)),
        Value::SharedStr(s) => {
            ast::ValueKind::String(ast::StringValue::new(s.as_ref(), false, SPAN))
        }
        Value::Enum(e) => ast::ValueKind::Enum(ast::Name::new(e.as_str(), SPAN)),
        Value::List(items) => ast::ValueKind::List(items.iter().map(value_to_ast).collect()),
        Value::Object(fields) => ast::ValueKind::Object(
            fields
                .iter()
                .map(|(k, v)| ast::ObjectField {
                    name: ast::Name::new(k.as_str(), SPAN),
                    value: value_to_ast(v),
                    span: SPAN,
                })
                .collect(),
        ),
        Value::Typed(obj) => ast::ValueKind::Object(
            obj.to_value_object()
                .iter()
                .map(|(k, v)| ast::ObjectField {
                    name: ast::Name::new(k.as_str(), SPAN),
                    value: value_to_ast(v),
                    span: SPAN,
                })
                .collect(),
        ),
    };
    ast::Value::new(kind, SPAN)
}
