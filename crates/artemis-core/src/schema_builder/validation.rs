//! GraphQL specification Section 3 schema validation.

use std::collections::HashSet;

use artemis_parser as ast;

use super::{PendingArgValues, PendingDirectiveArgs, SchemaValidationOptions};
use crate::coerce::{coerce_ast_value, coerce_input_value};
use crate::error::GraphQLError;
use crate::map::OrderedMap;
use crate::types::{
    AppliedDirective, DirectiveDef, FieldDef, InputObjectType, InputValueDef, Schema, TypeDef,
    TypeRef, is_builtin_scalar, is_introspection_type,
};
use crate::value::Value;

// ---------------------------------------------------------------------------
// Schema Validation (GraphQL spec Section 3)
// ---------------------------------------------------------------------------

#[expect(clippy::too_many_lines)]
pub(super) fn validate_schema(
    schema: &Schema,
    pending_dir_args: &[PendingDirectiveArgs<'_>],
    options: SchemaValidationOptions,
    errors: &mut Vec<GraphQLError>,
) {
    // 1. Validate root operation types.
    let query_name = schema.query_type_name();
    match schema.type_def(query_name) {
        Some(TypeDef::Object(_)) => {}
        Some(other) => errors.push(GraphQLError::new(format!(
            "Query root type must be Object type, it cannot be {} \"{}\".",
            other.kind_name(),
            other.name()
        ))),
        None => errors.push(GraphQLError::new(format!(
            "Query root type \"{query_name}\" is not defined in the schema."
        ))),
    }

    if let Some(mname) = schema.mutation_type_name() {
        if mname == query_name {
            errors.push(GraphQLError::new(format!(
                "Schema root types must be unique; query and mutation root types cannot both be \"{mname}\"."
            )));
        }
        match schema.type_def(mname) {
            Some(TypeDef::Object(_)) => {}
            Some(other) => errors.push(GraphQLError::new(format!(
                "Mutation root type must be Object type if provided, it cannot be {} \"{mname}\".",
                other.kind_name()
            ))),
            None => errors.push(GraphQLError::new(format!(
                "Mutation root type \"{mname}\" is not defined in the schema."
            ))),
        }
    }

    if let Some(sname) = schema.subscription_type_name() {
        if sname == query_name {
            errors.push(GraphQLError::new(format!(
                "Schema root types must be unique; query and subscription root types cannot both be \"{sname}\"."
            )));
        }
        if schema.mutation_type_name() == Some(sname) {
            errors.push(GraphQLError::new(format!(
                "Schema root types must be unique; mutation and subscription root types cannot both be \"{sname}\"."
            )));
        }
        match schema.type_def(sname) {
            Some(TypeDef::Object(_)) => {}
            Some(other) => errors.push(GraphQLError::new(format!(
                "Subscription root type must be Object type if provided, it cannot be {} \"{sname}\".",
                other.kind_name()
            ))),
            None => errors.push(GraphQLError::new(format!(
                "Subscription root type \"{sname}\" is not defined in the schema."
            ))),
        }
    }

    validate_applied_directives(
        schema,
        schema.applied_directives(),
        ast::DirectiveLocationKind::Schema,
        errors,
    );

    // 2. Validate directive definitions.
    for (dname, dir) in schema.directives() {
        if dir.locations.is_empty() {
            errors.push(GraphQLError::new(format!(
                "Directive \"@{dname}\" must define one or more locations."
            )));
        }
        validate_applied_directives(
            schema,
            &dir.directives,
            ast::DirectiveLocationKind::DirectiveDefinition,
            errors,
        );
        for (aname, arg) in &dir.arguments {
            validate_input_type_ref(schema, &arg.ty, || format!("@{dname}({aname}:)"), errors);
            validate_deprecated_input_value(
                || format!("directive argument \"@{dname}({aname}:)\""),
                arg,
                errors,
            );
            validate_applied_directives(
                schema,
                &arg.directives,
                ast::DirectiveLocationKind::ArgumentDefinition,
                errors,
            );
        }
    }
    validate_directive_cycles(schema, errors);

    // 3. Validate all user-defined types (and built-in scalar extensions).
    for (tname, ty) in schema.types() {
        if is_introspection_type(tname) {
            continue;
        }
        match ty {
            TypeDef::Scalar(s) => {
                validate_applied_directives(
                    schema,
                    &s.directives,
                    ast::DirectiveLocationKind::Scalar,
                    errors,
                );
                if is_builtin_scalar(tname)
                    && (s.specified_by_url.is_some()
                        || s.directives.iter().any(|d| d.name == "specifiedBy"))
                {
                    errors.push(GraphQLError::new(format!(
                        "Built-in scalar \"{tname}\" cannot have a \"@specifiedBy\" directive."
                    )));
                }
            }
            TypeDef::Object(o) => {
                validate_applied_directives(
                    schema,
                    &o.directives,
                    ast::DirectiveLocationKind::Object,
                    errors,
                );
                if o.fields.is_empty() {
                    errors.push(GraphQLError::new(format!(
                        "Type \"{tname}\" must define one or more fields."
                    )));
                }
                validate_output_fields(schema, tname, &o.fields, errors);
                validate_implemented_interfaces(
                    schema,
                    tname,
                    false,
                    &o.interfaces,
                    &o.fields,
                    options,
                    errors,
                );
            }
            TypeDef::Interface(i) => {
                validate_applied_directives(
                    schema,
                    &i.directives,
                    ast::DirectiveLocationKind::Interface,
                    errors,
                );
                if i.fields.is_empty() {
                    errors.push(GraphQLError::new(format!(
                        "Interface type \"{tname}\" must define one or more fields."
                    )));
                }
                validate_output_fields(schema, tname, &i.fields, errors);
                validate_implemented_interfaces(
                    schema,
                    tname,
                    true,
                    &i.interfaces,
                    &i.fields,
                    options,
                    errors,
                );
            }
            TypeDef::Union(u) => {
                validate_applied_directives(
                    schema,
                    &u.directives,
                    ast::DirectiveLocationKind::Union,
                    errors,
                );
                if u.possible_types.is_empty() {
                    errors.push(GraphQLError::new(format!(
                        "Union type \"{tname}\" must define one or more member types."
                    )));
                }
                for member in &u.possible_types {
                    match schema.type_def(member) {
                        Some(TypeDef::Object(_)) => {}
                        Some(_) => errors.push(GraphQLError::new(format!(
                            "Union type \"{tname}\" can only include Object types, it cannot include \"{member}\"."
                        ))),
                        None => errors.push(GraphQLError::new(format!(
                            "Union type \"{tname}\" includes unknown type \"{member}\"."
                        ))),
                    }
                }
            }
            TypeDef::Enum(e) => {
                validate_applied_directives(
                    schema,
                    &e.directives,
                    ast::DirectiveLocationKind::Enum,
                    errors,
                );
                if e.values.is_empty() {
                    errors.push(GraphQLError::new(format!(
                        "Enum type \"{tname}\" must define one or more values."
                    )));
                }
                for ev in e.values.values() {
                    validate_applied_directives(
                        schema,
                        &ev.directives,
                        ast::DirectiveLocationKind::EnumValue,
                        errors,
                    );
                }
            }
            TypeDef::InputObject(io) => {
                validate_applied_directives(
                    schema,
                    &io.directives,
                    ast::DirectiveLocationKind::InputObject,
                    errors,
                );
                if io.fields.is_empty() {
                    errors.push(GraphQLError::new(format!(
                        "Input Object type \"{tname}\" must define one or more fields."
                    )));
                }
                for (fname, field) in &io.fields {
                    validate_input_type_ref(
                        schema,
                        &field.ty,
                        || format!("{tname}.{fname}"),
                        errors,
                    );
                    validate_deprecated_input_value(
                        || format!("input field \"{tname}.{fname}\""),
                        field,
                        errors,
                    );
                    validate_applied_directives(
                        schema,
                        &field.directives,
                        ast::DirectiveLocationKind::InputFieldDefinition,
                        errors,
                    );
                    if io.is_one_of {
                        if field.ty.is_non_null() {
                            errors.push(GraphQLError::new(format!(
                                "OneOf input field \"{tname}.{fname}\" must be nullable."
                            )));
                        }
                        if field.default_value.is_some() || field.default_value_ast.is_some() {
                            errors.push(GraphQLError::new(format!(
                                "OneOf input field \"{tname}.{fname}\" cannot have a default value."
                            )));
                        }
                    }
                }
            }
        }
    }

    // 4. Validate arguments of applied directives in the schema.
    validate_pending_directive_args(schema, pending_dir_args, errors);

    // 5. Detect unbreakable input object cycles (both non-null and `@oneOf`).
    validate_input_object_cycles(schema, errors);
}

fn validate_applied_directives(
    schema: &Schema,
    directives: &[AppliedDirective],
    location: ast::DirectiveLocationKind,
    errors: &mut Vec<GraphQLError>,
) {
    if directives.is_empty() {
        return;
    }
    for (idx, applied) in directives.iter().enumerate() {
        let Some(def) = schema.directive(&applied.name) else {
            errors.push(GraphQLError::new(format!(
                "Unknown directive \"@{}\".",
                applied.name
            )));
            continue;
        };
        if !def.locations.contains(&location) {
            errors.push(GraphQLError::new(format!(
                "Directive \"@{}\" may not be used on {location}.",
                applied.name
            )));
        }
        if !def.is_repeatable
            && directives[..idx]
                .iter()
                .any(|prev| prev.name == applied.name)
        {
            errors.push(GraphQLError::new(format!(
                "The directive \"@{}\" can only be used once at this location.",
                applied.name
            )));
        }
    }
}

fn validate_pending_directive_args(
    schema: &Schema,
    pending_dir_args: &[PendingDirectiveArgs<'_>],
    errors: &mut Vec<GraphQLError>,
) {
    if pending_dir_args.is_empty() {
        return;
    }
    let empty_vars = OrderedMap::new();
    for entry in pending_dir_args {
        let dname = entry.directive_name.as_str();
        let Some(def) = schema.directive(dname) else {
            continue;
        };
        match &entry.arguments {
            PendingArgValues::AstBorrowed(args) => {
                validate_ast_directive_args(schema, dname, def, args, &empty_vars, errors);
            }
            PendingArgValues::AstOwned(args) => {
                validate_ast_directive_args(schema, dname, def, args, &empty_vars, errors);
            }
            PendingArgValues::Programmatic(args) => {
                for (aname, val) in args {
                    let Some(arg_def) = def.arguments.get(aname) else {
                        errors.push(GraphQLError::new(format!(
                            "Unknown argument \"{aname}\" on directive \"@{dname}\"."
                        )));
                        continue;
                    };
                    let path = format!("@{dname}({aname}:)");
                    if let Err(errs) = coerce_input_value(schema, val, &arg_def.ty, &path) {
                        errors.push(GraphQLError::new(format!(
                            "Invalid argument \"{aname}\" on directive \"@{dname}\": {}",
                            errs.join("; ")
                        )));
                    }
                }
                for (def_arg_name, arg_def) in &def.arguments {
                    if arg_def.ty.is_non_null()
                        && arg_def.default_value.is_none()
                        && arg_def.default_value_ast.is_none()
                        && !args.contains_key(def_arg_name)
                    {
                        errors.push(GraphQLError::new(format!(
                            "Directive \"@{dname}\" argument \"{def_arg_name}\" of type \"{}\" is required, but it was not provided.",
                            arg_def.ty
                        )));
                    }
                }
            }
        }
    }
}

fn validate_ast_directive_args(
    schema: &Schema,
    dname: &str,
    def: &DirectiveDef,
    args: &[ast::Argument],
    empty_vars: &OrderedMap<String, Value>,
    errors: &mut Vec<GraphQLError>,
) {
    for (idx, arg) in args.iter().enumerate() {
        let aname = arg.name.as_str();
        if args[..idx].iter().any(|prev| prev.name.as_str() == aname) {
            errors.push(GraphQLError::new(format!(
                "There can be only one argument named \"{aname}\" on directive \"@{dname}\"."
            )));
            continue;
        }
        let Some(arg_def) = def.arguments.get(aname) else {
            errors.push(GraphQLError::new(format!(
                "Unknown argument \"{aname}\" on directive \"@{dname}\"."
            )));
            continue;
        };
        if let Err(msg) = coerce_ast_value(schema, &arg.value, &arg_def.ty, empty_vars) {
            errors.push(GraphQLError::new(format!(
                "Invalid argument \"{aname}\" on directive \"@{dname}\": {msg}"
            )));
        }
    }
    for (def_arg_name, arg_def) in &def.arguments {
        if arg_def.ty.is_non_null()
            && arg_def.default_value.is_none()
            && arg_def.default_value_ast.is_none()
            && !args.iter().any(|a| a.name.as_str() == def_arg_name)
        {
            errors.push(GraphQLError::new(format!(
                "Directive \"@{dname}\" argument \"{def_arg_name}\" of type \"{}\" is required, but it was not provided.",
                arg_def.ty
            )));
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum DirectiveRefNode<'a> {
    Directive(&'a str),
    Type(&'a str),
}

fn visit_directive_refs<'a>(dir: &'a DirectiveDef, mut f: impl FnMut(DirectiveRefNode<'a>)) {
    for applied in &dir.directives {
        f(DirectiveRefNode::Directive(applied.name.as_str()));
    }
    for arg in dir.arguments.values() {
        f(DirectiveRefNode::Type(arg.ty.type_name()));
        for applied in &arg.directives {
            f(DirectiveRefNode::Directive(applied.name.as_str()));
        }
    }
}

fn visit_node_refs<'a>(
    schema: &'a Schema,
    node: DirectiveRefNode<'a>,
    mut f: impl FnMut(DirectiveRefNode<'a>),
) {
    match node {
        DirectiveRefNode::Directive(dname) => {
            if let Some(dir) = schema.directive(dname) {
                visit_directive_refs(dir, f);
            }
        }
        DirectiveRefNode::Type(tname) => {
            let Some(ty) = schema.type_def(tname) else {
                return;
            };
            match ty {
                TypeDef::Scalar(s) => {
                    for applied in &s.directives {
                        f(DirectiveRefNode::Directive(applied.name.as_str()));
                    }
                }
                TypeDef::Object(o) => {
                    for applied in &o.directives {
                        f(DirectiveRefNode::Directive(applied.name.as_str()));
                    }
                    for iface in &o.interfaces {
                        f(DirectiveRefNode::Type(iface.as_str()));
                    }
                    for field in o.fields.values() {
                        f(DirectiveRefNode::Type(field.ty.type_name()));
                        for applied in &field.directives {
                            f(DirectiveRefNode::Directive(applied.name.as_str()));
                        }
                        for arg in field.arguments.values() {
                            f(DirectiveRefNode::Type(arg.ty.type_name()));
                            for applied in &arg.directives {
                                f(DirectiveRefNode::Directive(applied.name.as_str()));
                            }
                        }
                    }
                }
                TypeDef::Interface(i) => {
                    for applied in &i.directives {
                        f(DirectiveRefNode::Directive(applied.name.as_str()));
                    }
                    for iface in &i.interfaces {
                        f(DirectiveRefNode::Type(iface.as_str()));
                    }
                    for field in i.fields.values() {
                        f(DirectiveRefNode::Type(field.ty.type_name()));
                        for applied in &field.directives {
                            f(DirectiveRefNode::Directive(applied.name.as_str()));
                        }
                        for arg in field.arguments.values() {
                            f(DirectiveRefNode::Type(arg.ty.type_name()));
                            for applied in &arg.directives {
                                f(DirectiveRefNode::Directive(applied.name.as_str()));
                            }
                        }
                    }
                }
                TypeDef::Union(u) => {
                    for applied in &u.directives {
                        f(DirectiveRefNode::Directive(applied.name.as_str()));
                    }
                    for member in &u.possible_types {
                        f(DirectiveRefNode::Type(member.as_str()));
                    }
                }
                TypeDef::Enum(e) => {
                    for applied in &e.directives {
                        f(DirectiveRefNode::Directive(applied.name.as_str()));
                    }
                    for ev in e.values.values() {
                        for applied in &ev.directives {
                            f(DirectiveRefNode::Directive(applied.name.as_str()));
                        }
                    }
                }
                TypeDef::InputObject(io) => {
                    for applied in &io.directives {
                        f(DirectiveRefNode::Directive(applied.name.as_str()));
                    }
                    for field in io.fields.values() {
                        f(DirectiveRefNode::Type(field.ty.type_name()));
                        for applied in &field.directives {
                            f(DirectiveRefNode::Directive(applied.name.as_str()));
                        }
                    }
                }
            }
        }
    }
}

fn validate_directive_cycles(schema: &Schema, errors: &mut Vec<GraphQLError>) {
    for (dname, dir) in schema.directives() {
        let dname_str = dname.as_str();
        // Fast skip: a directive with no applied directives on itself or its arguments
        // and whose argument types are all built-in scalars with no applied directives
        // cannot reach itself.
        let has_direct_self = dir.directives.iter().any(|d| d.name == dname_str)
            || dir
                .arguments
                .values()
                .any(|a| a.directives.iter().any(|d| d.name == dname_str));
        if has_direct_self {
            errors.push(GraphQLError::new(format!(
                "Directive \"@{dname_str}\" cannot reference itself directly."
            )));
        }

        let target = DirectiveRefNode::Directive(dname_str);
        let mut stack: Vec<DirectiveRefNode<'_>> = Vec::new();
        let mut visited: HashSet<DirectiveRefNode<'_>> = HashSet::new();

        visit_directive_refs(dir, |neighbor| {
            if neighbor != target && visited.insert(neighbor) {
                stack.push(neighbor);
            }
        });

        while let Some(node) = stack.pop() {
            let mut found_cycle = false;
            visit_node_refs(schema, node, |neighbor| {
                if neighbor == target {
                    found_cycle = true;
                } else if visited.insert(neighbor) {
                    stack.push(neighbor);
                }
            });
            if found_cycle {
                errors.push(GraphQLError::new(format!(
                    "Directive \"@{dname_str}\" cannot reference itself indirectly."
                )));
                break;
            }
        }
    }
}

fn validate_deprecated_input_value(
    label: impl FnOnce() -> String,
    iv: &InputValueDef,
    errors: &mut Vec<GraphQLError>,
) {
    if iv.deprecation.is_some()
        && iv.ty.is_non_null()
        && iv.default_value.is_none()
        && iv.default_value_ast.is_none()
    {
        errors.push(GraphQLError::new(format!(
            "Required {} cannot be deprecated.",
            label()
        )));
    }
}

fn validate_output_type_ref(
    schema: &Schema,
    ty: &TypeRef,
    location: impl FnOnce() -> String,
    errors: &mut Vec<GraphQLError>,
) {
    let named = ty.type_name();
    match schema.type_def(named) {
        Some(def) if def.is_output_type() => {}
        Some(_) => errors.push(GraphQLError::new(format!(
            "The type of {} must be Output Type but got: \"{ty}\".",
            location()
        ))),
        None => errors.push(GraphQLError::new(format!(
            "Unknown type \"{named}\" referenced by {}.",
            location()
        ))),
    }
}

fn validate_input_type_ref(
    schema: &Schema,
    ty: &TypeRef,
    location: impl FnOnce() -> String,
    errors: &mut Vec<GraphQLError>,
) {
    let named = ty.type_name();
    match schema.type_def(named) {
        Some(def) if def.is_input_type() => {}
        Some(_) => errors.push(GraphQLError::new(format!(
            "The type of {} must be Input Type but got: \"{ty}\".",
            location()
        ))),
        None => errors.push(GraphQLError::new(format!(
            "Unknown type \"{named}\" referenced by {}.",
            location()
        ))),
    }
}

fn validate_output_fields(
    schema: &Schema,
    owner_name: &str,
    fields: &OrderedMap<String, FieldDef>,
    errors: &mut Vec<GraphQLError>,
) {
    for (fname, field) in fields {
        validate_output_type_ref(
            schema,
            &field.ty,
            || format!("{owner_name}.{fname}"),
            errors,
        );
        validate_applied_directives(
            schema,
            &field.directives,
            ast::DirectiveLocationKind::FieldDefinition,
            errors,
        );
        for (aname, arg) in &field.arguments {
            validate_input_type_ref(
                schema,
                &arg.ty,
                || format!("{owner_name}.{fname}({aname}:)"),
                errors,
            );
            validate_deprecated_input_value(
                || format!("argument \"{owner_name}.{fname}({aname}:)\""),
                arg,
                errors,
            );
            validate_applied_directives(
                schema,
                &arg.directives,
                ast::DirectiveLocationKind::ArgumentDefinition,
                errors,
            );
        }
    }
}

fn validate_implemented_interfaces(
    schema: &Schema,
    type_name: &str,
    is_interface: bool,
    interfaces: &[String],
    fields: &OrderedMap<String, FieldDef>,
    options: SchemaValidationOptions,
    errors: &mut Vec<GraphQLError>,
) {
    if interfaces.is_empty() {
        return;
    }
    let mut implemented_set: Option<HashSet<&str>> = None;

    for iface_name in interfaces {
        if iface_name == type_name {
            errors.push(GraphQLError::new(format!(
                "Type \"{type_name}\" cannot implement itself because it would create a circular reference."
            )));
            continue;
        }
        let Some(iface_def) = schema.type_def(iface_name) else {
            errors.push(GraphQLError::new(format!(
                "Type \"{type_name}\" implements unknown interface \"{iface_name}\"."
            )));
            continue;
        };
        let Some(iface) = iface_def.as_interface() else {
            errors.push(GraphQLError::new(format!(
                "Type \"{type_name}\" may only implement Interface types, it cannot implement \"{iface_name}\"."
            )));
            continue;
        };

        // Transitive interface requirement (spec Section 3.6 & 3.7).
        if !iface.interfaces.is_empty() {
            if interfaces.len() <= 12 {
                for parent_iface in &iface.interfaces {
                    if !interfaces.iter().any(|s| s == parent_iface) {
                        errors.push(GraphQLError::new(format!(
                            "{} \"{type_name}\" must implement \"{parent_iface}\" because it is implemented by \"{iface_name}\".",
                            if is_interface { "Interface" } else { "Type" }
                        )));
                    }
                }
            } else {
                let set = implemented_set
                    .get_or_insert_with(|| interfaces.iter().map(String::as_str).collect());
                for parent_iface in &iface.interfaces {
                    if !set.contains(parent_iface.as_str()) {
                        errors.push(GraphQLError::new(format!(
                            "{} \"{type_name}\" must implement \"{parent_iface}\" because it is implemented by \"{iface_name}\".",
                            if is_interface { "Interface" } else { "Type" }
                        )));
                    }
                }
            }
        }

        // Field & argument covariance / compatibility checks.
        for (ifield_name, ifield) in &iface.fields {
            let Some(impl_field) = fields.get(ifield_name) else {
                errors.push(GraphQLError::new(format!(
                    "Interface field \"{iface_name}.{ifield_name}\" expected but \"{type_name}\" does not provide it."
                )));
                continue;
            };

            if !schema.is_subtype(&impl_field.ty, &ifield.ty) {
                errors.push(GraphQLError::new(format!(
                    "Interface field \"{iface_name}.{ifield_name}\" expects type \"{}\" but \"{type_name}.{ifield_name}\" is type \"{}\".",
                    ifield.ty, impl_field.ty
                )));
            }

            if !options.allows_implementer_deprecation()
                && impl_field.deprecation.is_some()
                && ifield.deprecation.is_none()
            {
                errors.push(GraphQLError::new(format!(
                    "{} field \"{type_name}.{ifield_name}\" cannot be deprecated because interface field \"{iface_name}.{ifield_name}\" is not deprecated.",
                    if is_interface { "Interface" } else { "Object" }
                )));
            }

            // Every interface argument must exist with identical type.
            for (iarg_name, iarg) in &ifield.arguments {
                let Some(impl_arg) = impl_field.arguments.get(iarg_name) else {
                    errors.push(GraphQLError::new(format!(
                        "Interface field argument \"{iface_name}.{ifield_name}({iarg_name}:)\" expected but \"{type_name}.{ifield_name}\" does not provide it."
                    )));
                    continue;
                };
                if impl_arg.ty != iarg.ty {
                    errors.push(GraphQLError::new(format!(
                        "Interface field argument \"{iface_name}.{ifield_name}({iarg_name}:)\" expects type \"{}\" but \"{type_name}.{ifield_name}({iarg_name}:)\" is type \"{}\".",
                        iarg.ty, impl_arg.ty
                    )));
                }
            }

            // Additional arguments on the implementing field must be nullable (or have default?).
            // Per GraphQL spec Section 3.6: additional arguments MUST NOT be required (non-null without default).
            // Note: spec strictly states additional arguments must NOT be non-null (even with default? Actually
            // spec 3.6.2 says `IsValidImplementationFieldType`: additional args must be nullable, i.e. not NonNull!).
            for (impl_arg_name, impl_arg) in &impl_field.arguments {
                if !ifield.arguments.contains_key(impl_arg_name) && impl_arg.ty.is_non_null() {
                    errors.push(GraphQLError::new(format!(
                        "Object field argument \"{type_name}.{ifield_name}({impl_arg_name}:)\" is of required type \"{}\" but is not also provided by the Interface field \"{iface_name}.{ifield_name}\".",
                        impl_arg.ty
                    )));
                }
            }
        }
    }
}

/// Explicit 3-state DFS visit state (`Unvisited` -> `Visiting(idx)` -> `Visited`).
#[derive(Clone, Copy)]
enum CycleVisitState {
    Unvisited,
    Visiting(usize),
    Visited,
}

fn find_unbreakable_input_objects(schema: &Schema) -> Vec<usize> {
    let types = schema.types.as_slice();
    // O(V + E) Horn-SAT fixed point for `InputObjectHasUnbreakableCycle` (GraphQL spec §3.10):
    // - A regular InputObject is inhabited iff every Non-Null non-List InputObject field is inhabited.
    // - A `@oneOf` InputObject is inhabited iff at least one field is non-InputObject/List or an inhabited InputObject.
    // An InputObject has an unbreakable cycle iff it is not inhabited in the least fixed point.
    let mut remaining_deps = vec![0usize; types.len()];
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); types.len()];
    let mut queue: Vec<usize> = Vec::new();
    let mut seen_targets: Vec<usize> = Vec::new();

    for (idx, (_, ty)) in types.iter().enumerate() {
        let TypeDef::InputObject(io) = ty else {
            continue;
        };
        if io.fields.is_empty() {
            // Empty input objects are already reported by `INPUT_FIELDS_DEFINED`.
            continue;
        }
        seen_targets.clear();
        if io.is_one_of {
            let mut immediately_inhabited = false;
            for (_, field) in &io.fields {
                if let TypeRef::Named(target_name) = field.ty.nullable_type()
                    && let Some((target_idx, TypeDef::InputObject(_))) =
                        schema.types.get_full(target_name)
                {
                    if !seen_targets.contains(&target_idx) {
                        seen_targets.push(target_idx);
                        dependents[target_idx].push(idx);
                    }
                } else {
                    immediately_inhabited = true;
                    break;
                }
            }
            if immediately_inhabited {
                queue.push(idx);
            } else {
                remaining_deps[idx] = 1;
            }
        } else {
            for (_, field) in &io.fields {
                if let TypeRef::NonNull(inner) = &field.ty
                    && let TypeRef::Named(target_name) = inner.as_ref()
                    && let Some((target_idx, TypeDef::InputObject(_))) =
                        schema.types.get_full(target_name)
                    && !seen_targets.contains(&target_idx)
                {
                    seen_targets.push(target_idx);
                    dependents[target_idx].push(idx);
                    remaining_deps[idx] += 1;
                }
            }
            if remaining_deps[idx] == 0 {
                queue.push(idx);
            }
        }
    }

    while let Some(v) = queue.pop() {
        for &u in &dependents[v] {
            if remaining_deps[u] > 0 {
                remaining_deps[u] -= 1;
                if remaining_deps[u] == 0 {
                    queue.push(u);
                }
            }
        }
    }

    remaining_deps
}

fn validate_input_object_cycles(schema: &Schema, errors: &mut Vec<GraphQLError>) {
    let types = schema.types.as_slice();
    // Fast check: skip allocating state if no InputObject references another InputObject
    // via a Non-Null field (regular) or any non-List field (`@oneOf`).
    let has_candidate_edge = types.iter().any(|(_, ty)| {
        let TypeDef::InputObject(io) = ty else {
            return false;
        };
        if io.is_one_of {
            io.fields.as_slice().iter().any(|(_, field)| {
                matches!(
                    field.ty.nullable_type(),
                    TypeRef::Named(target)
                        if matches!(schema.type_def(target), Some(TypeDef::InputObject(_)))
                )
            })
        } else {
            io.fields.as_slice().iter().any(|(_, field)| {
                matches!(
                    &field.ty,
                    TypeRef::NonNull(inner)
                        if matches!(
                            inner.as_ref(),
                            TypeRef::Named(target)
                                if matches!(schema.type_def(target), Some(TypeDef::InputObject(_)))
                        )
                )
            })
        }
    });
    if !has_candidate_edge {
        return;
    }

    let remaining_deps = find_unbreakable_input_objects(schema);
    if remaining_deps.iter().all(|&d| d == 0) {
        return;
    }

    // First report pure non-null cycles with the detailed field-chain diagnostic.
    let mut state = vec![CycleVisitState::Unvisited; types.len()];
    let mut path: Vec<(usize, &str, &str)> = Vec::new();
    let mut reported = vec![false; types.len()];

    for (idx, (_, ty)) in types.iter().enumerate() {
        if let TypeDef::InputObject(io) = ty
            && remaining_deps[idx] > 0
            && matches!(state[idx], CycleVisitState::Unvisited)
        {
            detect_input_cycle(
                schema,
                idx,
                io,
                &mut state,
                &mut path,
                &mut reported,
                errors,
            );
        }
    }

    // Report any remaining unbreakable cycles (such as those involving `@oneOf`).
    for (idx, (_, ty)) in types.iter().enumerate() {
        if let TypeDef::InputObject(io) = ty
            && remaining_deps[idx] > 0
            && !reported[idx]
        {
            errors.push(GraphQLError::new(format!(
                "Input Object \"{}\" cannot reference itself in an unbreakable cycle.",
                io.name
            )));
        }
    }
}

fn detect_input_cycle<'a>(
    schema: &'a Schema,
    type_idx: usize,
    io: &'a InputObjectType,
    state: &mut [CycleVisitState],
    path: &mut Vec<(usize, &'a str, &'a str)>,
    reported: &mut [bool],
    errors: &mut Vec<GraphQLError>,
) {
    let name = io.name.as_str();
    state[type_idx] = CycleVisitState::Visiting(path.len());

    for (fname, field) in &io.fields {
        // Only direct non-null references (`T!`, NOT `[T!]!`) create pure non-null cycles.
        if let TypeRef::NonNull(inner) = &field.ty
            && let TypeRef::Named(target_name) = inner.as_ref()
            && let Some((target_idx, TypeDef::InputObject(target_io))) =
                schema.types.get_full(target_name)
        {
            path.push((type_idx, name, fname.as_str()));
            match state[target_idx] {
                CycleVisitState::Visiting(cycle_start) => {
                    for &(idx, _, _) in &path[cycle_start..] {
                        reported[idx] = true;
                    }
                    reported[target_idx] = true;
                    let cycle_str = path[cycle_start..]
                        .iter()
                        .map(|(_, t, f)| format!("{t}.{f}"))
                        .collect::<Vec<_>>()
                        .join(" -> ");
                    errors.push(GraphQLError::new(format!(
                        "Cannot reference Input Object \"{}\" within itself through a series of non-null fields: {cycle_str}.",
                        target_io.name
                    )));
                }
                CycleVisitState::Visited => {}
                CycleVisitState::Unvisited => {
                    detect_input_cycle(
                        schema, target_idx, target_io, state, path, reported, errors,
                    );
                }
            }
            path.pop();
        }
    }

    state[type_idx] = CycleVisitState::Visited;
}
