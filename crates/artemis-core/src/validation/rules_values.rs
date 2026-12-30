//! Argument, input value literal, and directive validation rules
//! (GraphQL spec Sections 5.4, 5.6, 5.7).

use std::collections::HashSet;

use artemis_parser as ast;

use crate::coerce::{ast_contains_variable, coerce_scalar_literal};
use crate::map::OrderedMap;
use crate::types::{FieldDef, InputValueDef, Schema, TypeDef, TypeRef, is_builtin_scalar};
use crate::validation::ValidationErrors;
use crate::validation::rules_variables::{VarUsage, collect_value_var_usages};

/// Check field arguments against schema definitions and collect any embedded
/// variable usages in a single pass.
#[allow(clippy::too_many_arguments)]
pub(crate) fn check_field_arguments_and_vars<'a>(
    schema: &'a Schema,
    parent_name: Option<&str>,
    field_name: &str,
    field_def: Option<&'a FieldDef>,
    args: &'a [ast::Argument],
    field_span: ast::Span,
    var_usages: &mut Vec<VarUsage<'a>>,
    errors: &mut ValidationErrors,
) {
    if !args.is_empty() {
        check_unique_argument_names(args, errors);
        for arg in args {
            check_unique_input_field_names(&arg.value, errors);
        }
    }

    if let (Some(parent), Some(fdef)) = (parent_name, field_def) {
        check_arguments_against_defs_and_vars(
            schema,
            ArgOwner::Field(parent, field_name),
            &fdef.arguments,
            args,
            field_span,
            var_usages,
            errors,
        );
    } else if !args.is_empty() {
        for arg in args {
            if matches!(
                arg.value.kind,
                ast::ValueKind::Variable(_) | ast::ValueKind::List(_) | ast::ValueKind::Object(_)
            ) {
                collect_value_var_usages(schema, &arg.value, None, false, false, var_usages);
            }
        }
    }
}

/// 5.7.1 `KnownDirectives` + 5.7.2 `DirectivesAreInValidLocations` + 5.7.3 `UniqueDirectivesPerLocation`
/// plus directive argument validation and variable usage collection.
pub(crate) fn check_directives_and_vars<'a>(
    schema: &'a Schema,
    directives: &'a [ast::Directive],
    location: ast::DirectiveLocationKind,
    var_usages: &mut Vec<VarUsage<'a>>,
    errors: &mut ValidationErrors,
) {
    if directives.is_empty() {
        return;
    }
    let mut seen_stack: [&str; 4] = [""; 4];
    let mut seen_count = 0usize;
    let mut seen_overflow: Option<HashSet<&str>> = None;

    for dir in directives {
        let name = dir.name.as_str();
        if !dir.arguments.is_empty() {
            check_unique_argument_names(&dir.arguments, errors);
            for arg in &dir.arguments {
                check_unique_input_field_names(&arg.value, errors);
            }
        }

        let Some(def) = schema.directive(name) else {
            errors.push(format!("Unknown directive \"@{name}\"."), dir.span);
            for arg in &dir.arguments {
                if matches!(
                    arg.value.kind,
                    ast::ValueKind::Variable(_)
                        | ast::ValueKind::List(_)
                        | ast::ValueKind::Object(_)
                ) {
                    collect_value_var_usages(schema, &arg.value, None, false, false, var_usages);
                }
            }
            continue;
        };

        if !def.locations.contains(&location) {
            errors.push(
                format!("Directive \"@{name}\" may not be used on {location}."),
                dir.span,
            );
        }

        if !def.is_repeatable {
            let duplicate = if let Some(set) = &mut seen_overflow {
                !set.insert(name)
            } else if seen_stack[..seen_count].contains(&name) {
                true
            } else if seen_count < seen_stack.len() {
                seen_stack[seen_count] = name;
                seen_count += 1;
                false
            } else {
                let mut set = HashSet::with_capacity(8);
                for &s in &seen_stack {
                    set.insert(s);
                }
                set.insert(name);
                seen_overflow = Some(set);
                false
            };
            if duplicate {
                errors.push(
                    format!("The directive \"@{name}\" can only be used once at this location."),
                    dir.span,
                );
            }
        }

        if !dir.arguments.is_empty() || !def.arguments.is_empty() {
            check_arguments_against_defs_and_vars(
                schema,
                ArgOwner::Directive(name),
                &def.arguments,
                &dir.arguments,
                dir.span,
                var_usages,
                errors,
            );
        }
    }
}

/// 5.4.2 `UniqueArgumentNames`
fn check_unique_argument_names(args: &[ast::Argument], errors: &mut ValidationErrors) {
    if args.len() <= 1 {
        return;
    }
    if args.len() <= 8 {
        let mut seen = [""; 8];
        for (i, arg) in args.iter().enumerate() {
            let aname = arg.name.as_str();
            if seen[..i].contains(&aname) {
                errors.push(
                    format!("There can be only one argument named \"{aname}\"."),
                    arg.name.span,
                );
            }
            seen[i] = aname;
        }
        return;
    }
    let mut seen: HashSet<&str> = HashSet::with_capacity(args.len());
    for arg in args {
        let aname = arg.name.as_str();
        if !seen.insert(aname) {
            errors.push(
                format!("There can be only one argument named \"{aname}\"."),
                arg.name.span,
            );
        }
    }
}

#[derive(Clone, Copy)]
enum ArgOwner<'a> {
    Field(&'a str, &'a str),
    Directive(&'a str),
}

impl ArgOwner<'_> {
    fn lower_label(self) -> String {
        match self {
            Self::Field(parent, field) => format!("field \"{parent}.{field}\""),
            Self::Directive(name) => format!("directive \"@{name}\""),
        }
    }

    fn upper_label(self) -> String {
        match self {
            Self::Field(parent, field) => format!("Field \"{parent}.{field}\""),
            Self::Directive(name) => format!("Directive \"@{name}\""),
        }
    }
}

/// 5.4.1 `KnownArgumentNames` + 5.4.2.1 `ProvidedRequiredArguments` + 5.6.1 `ValuesOfCorrectType`
/// plus variable usage collection in the same pass.
fn check_arguments_against_defs_and_vars<'a>(
    schema: &'a Schema,
    owner: ArgOwner<'_>,
    arg_defs: &'a OrderedMap<String, InputValueDef>,
    args: &'a [ast::Argument],
    owner_span: ast::Span,
    var_usages: &mut Vec<VarUsage<'a>>,
    errors: &mut ValidationErrors,
) {
    for arg in args {
        let aname = arg.name.as_str();
        let def = arg_defs.get(aname);
        if let Some(d) = def {
            check_value_of_correct_type(schema, &arg.value, &d.ty, errors);
        } else {
            errors.push(
                format!("Unknown argument \"{aname}\" on {}.", owner.lower_label()),
                arg.span,
            );
        }

        if matches!(
            arg.value.kind,
            ast::ValueKind::Variable(_) | ast::ValueKind::List(_) | ast::ValueKind::Object(_)
        ) {
            let expected_ty = def.map(|d| &d.ty);
            let has_default =
                def.is_some_and(|d| d.default_value.is_some() || d.default_value_ast.is_some());
            collect_value_var_usages(
                schema,
                &arg.value,
                expected_ty,
                has_default,
                false,
                var_usages,
            );
        }
    }

    for (aname, def) in arg_defs {
        if def.ty.is_non_null() && def.default_value.is_none() && def.default_value_ast.is_none() {
            let provided = args.iter().any(|a| a.name.as_str() == aname);
            if !provided {
                errors.push(
                    format!(
                        "{} argument \"{aname}\" of type \"{}\" is required, but it was not provided.",
                        owner.upper_label(),
                        def.ty
                    ),
                    owner_span,
                );
            }
        }
    }
}

/// 5.6.3 `UniqueInputFieldNames`
pub(crate) fn check_unique_input_field_names(value: &ast::Value, errors: &mut ValidationErrors) {
    match &value.kind {
        ast::ValueKind::List(items) => {
            for item in items {
                check_unique_input_field_names(item, errors);
            }
        }
        ast::ValueKind::Object(fields) => {
            if fields.len() <= 1 {
                if let Some(f) = fields.first() {
                    check_unique_input_field_names(&f.value, errors);
                }
                return;
            }
            if fields.len() <= 8 {
                let mut seen = [""; 8];
                for (i, f) in fields.iter().enumerate() {
                    let fname = f.name.as_str();
                    if seen[..i].contains(&fname) {
                        errors.push(
                            format!("There can be only one input field named \"{fname}\"."),
                            f.name.span,
                        );
                    }
                    seen[i] = fname;
                    check_unique_input_field_names(&f.value, errors);
                }
                return;
            }
            let mut seen: HashSet<&str> = HashSet::with_capacity(fields.len());
            for f in fields {
                let fname = f.name.as_str();
                if !seen.insert(fname) {
                    errors.push(
                        format!("There can be only one input field named \"{fname}\"."),
                        f.name.span,
                    );
                }
                check_unique_input_field_names(&f.value, errors);
            }
        }
        _ => {}
    }
}

/// 5.6.1 `ValuesOfCorrectType`
#[allow(clippy::too_many_lines)]
pub(crate) fn check_value_of_correct_type(
    schema: &Schema,
    value: &ast::Value,
    expected_ty: &TypeRef,
    errors: &mut ValidationErrors,
) {
    // Variable type checking is handled by VariablesInAllowedPosition (5.8.5).
    if matches!(value.kind, ast::ValueKind::Variable(_)) {
        return;
    }

    match expected_ty {
        TypeRef::NonNull(inner) => {
            if matches!(value.kind, ast::ValueKind::Null) {
                errors.push(
                    format!("Expected value of type \"{expected_ty}\", found null."),
                    value.span,
                );
                return;
            }
            check_value_of_correct_type(schema, value, inner, errors);
        }
        TypeRef::List(inner) => {
            if matches!(value.kind, ast::ValueKind::Null) {
                return;
            }
            match &value.kind {
                ast::ValueKind::List(items) => {
                    for item in items {
                        check_value_of_correct_type(schema, item, inner, errors);
                    }
                }
                _ => {
                    // Single non-list value is valid for list input types if it matches the item type.
                    check_value_of_correct_type(schema, value, inner, errors);
                }
            }
        }
        TypeRef::Named(name) => {
            if matches!(value.kind, ast::ValueKind::Null) {
                return;
            }
            let Some(type_def) = schema.type_def(name) else {
                return;
            };
            match type_def {
                TypeDef::Scalar(scalar) => {
                    // Untyped custom scalar literals may embed variables (checked at execution).
                    if scalar.coercer.is_none()
                        && !is_builtin_scalar(&scalar.name)
                        && ast_contains_variable(value)
                    {
                        return;
                    }
                    if let Err(err) = coerce_scalar_literal(scalar, value) {
                        errors.push_field_error(err, value.span);
                    }
                }
                TypeDef::Enum(enum_ty) => match &value.kind {
                    ast::ValueKind::Enum(ev) => {
                        let ev_str = ev.as_str();
                        if !enum_ty.values.contains_key(ev_str) {
                            errors.push(
                                format!(
                                    "Value \"{ev_str}\" does not exist in \"{}\" enum.",
                                    enum_ty.name
                                ),
                                value.span,
                            );
                        }
                    }
                    _ => errors.push(
                        format!("Enum \"{}\" cannot represent non-enum value.", enum_ty.name),
                        value.span,
                    ),
                },
                TypeDef::InputObject(input_obj) => {
                    let ast::ValueKind::Object(fields) = &value.kind else {
                        errors.push(
                            format!(
                                "Expected value of type \"{}\", found non-object value.",
                                input_obj.name
                            ),
                            value.span,
                        );
                        return;
                    };

                    for f in fields {
                        let fname = f.name.as_str();
                        if let Some(fdef) = input_obj.fields.get(fname) {
                            check_value_of_correct_type(schema, &f.value, &fdef.ty, errors);
                        } else {
                            errors.push(
                                format!(
                                    "Field \"{fname}\" is not defined by type \"{}\".",
                                    input_obj.name
                                ),
                                f.span,
                            );
                        }
                    }

                    for (fname, fdef) in &input_obj.fields {
                        if fdef.ty.is_non_null()
                            && fdef.default_value.is_none()
                            && fdef.default_value_ast.is_none()
                            && !fields.iter().any(|f| f.name.as_str() == fname)
                        {
                            errors.push(
                                format!(
                                    "Field \"{}.{fname}\" of required type \"{}\" was not provided.",
                                    input_obj.name, fdef.ty
                                ),
                                value.span,
                            );
                        }
                    }

                    if input_obj.is_one_of {
                        if fields.len() != 1 {
                            errors.push(
                                format!(
                                    "OneOf Input Object \"{}\" must specify exactly one key.",
                                    input_obj.name
                                ),
                                value.span,
                            );
                        } else if let Some(only) = fields.first()
                            && matches!(only.value.kind, ast::ValueKind::Null)
                        {
                            errors.push(
                                format!(
                                    "Field \"{}.{}\" must be non-null.",
                                    input_obj.name,
                                    only.name.as_str()
                                ),
                                only.value.span,
                            );
                        }
                    }
                }
                _ => {}
            }
        }
    }
}
