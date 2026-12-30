//! Variable validation rules (GraphQL spec Section 5.8):
//! - 5.8.1 Variable Uniqueness (`UniqueVariableNames`)
//! - 5.8.2 Variables Are Input Types (`VariablesAreInputTypes`)
//! - 5.8.3 All Variable Uses Defined (`NoUndefinedVariables`)
//! - 5.8.4 All Variables Used (`NoUnusedVariables`)
//! - 5.8.5 All Variable Usages are Allowed (`VariablesInAllowedPosition`)

use std::collections::HashSet;

use artemis_parser as ast;

use crate::map::OrderedMap;
use crate::types::{Schema, TypeDef, TypeRef};
use crate::validation::ValidationErrors;
use crate::validation::rules_values::{
    check_directives_and_vars, check_unique_input_field_names, check_value_of_correct_type,
};

#[derive(Clone, Copy)]
pub(crate) struct VarUsage<'a> {
    pub(crate) name: &'a str,
    pub(crate) span: ast::Span,
    pub(crate) expected_type: Option<&'a TypeRef>,
    pub(crate) has_location_default: bool,
    pub(crate) is_one_of_field: bool,
}

/// Validate an operation's variable definitions in one pass:
/// 5.5.1.2 `KnownTypeNames`, 5.6.1/5.6.3 default value checks,
/// 5.7.* variable directives, 5.8.1 `UniqueVariableNames`, 5.8.2 `VariablesAreInputTypes`.
pub(crate) fn check_operation_var_defs(
    schema: &Schema,
    op: &ast::OperationDefinition,
    errors: &mut ValidationErrors,
) {
    let vds = &op.variable_definitions;
    let mut seen_small = [""; 8];
    let mut seen_large: Option<HashSet<&str>> = if vds.len() > 8 {
        Some(HashSet::with_capacity(vds.len()))
    } else {
        None
    };
    let mut dummy_usages = Vec::new();

    for (i, vd) in vds.iter().enumerate() {
        let vname = vd.name.as_str();
        // 5.8.1 UniqueVariableNames
        if let Some(set) = &mut seen_large {
            if !set.insert(vname) {
                errors.push(
                    format!("There can be only one variable named \"${vname}\"."),
                    vd.name.span,
                );
            }
        } else {
            if seen_small[..i].contains(&vname) {
                errors.push(
                    format!("There can be only one variable named \"${vname}\"."),
                    vd.name.span,
                );
            }
            seen_small[i] = vname;
        }

        // 5.5.1.2 KnownTypeNames + 5.8.2 VariablesAreInputTypes (single schema lookup)
        let named_node = vd.ty.type_name();
        let named_str = named_node.as_str();
        let is_valid_input = match schema.type_def(named_str) {
            None => {
                errors.push(format!("Unknown type \"{named_str}\"."), named_node.span);
                false
            }
            Some(td) if !td.is_input_type() => {
                let ty = TypeRef::from_ast(&vd.ty);
                errors.push(
                    format!("Variable \"${vname}\" cannot be non-input type \"{ty}\"."),
                    vd.ty.span(),
                );
                false
            }
            Some(_) => true,
        };

        // 5.7.* Directives on variable definition
        if !vd.directives.is_empty() {
            check_directives_and_vars(
                schema,
                &vd.directives,
                ast::DirectiveLocationKind::VariableDefinition,
                &mut dummy_usages,
                errors,
            );
        }

        // 5.6.1 / 5.6.3 Default value validation
        if let Some(default_val) = &vd.default_value {
            check_unique_input_field_names(default_val, errors);
            if is_valid_input {
                let var_ty = TypeRef::from_ast(&vd.ty);
                check_value_of_correct_type(schema, default_val, &var_ty, errors);
            }
        }
    }
}

/// 5.8.3 `NoUndefinedVariables` + 5.8.4 `NoUnusedVariables` + 5.8.5 `VariablesInAllowedPosition`
pub(crate) fn check_operation_var_usages(
    schema: &Schema,
    op: &ast::OperationDefinition,
    all_usages: &[VarUsage<'_>],
    errors: &mut ValidationErrors,
) {
    let vds = &op.variable_definitions;
    let mut var_defs: OrderedMap<&str, (&ast::VariableDefinition, bool)> =
        OrderedMap::with_capacity(vds.len());
    for vd in vds {
        let name = vd.name.as_str();
        if !var_defs.contains_key(name) {
            var_defs.push_unique(name, (vd, false));
        }
    }

    for usage in all_usages {
        let Some((idx, &(var_def, _))) = var_defs.get_full(usage.name) else {
            let op_suffix = op
                .name
                .as_ref()
                .map_or_else(String::new, |n| format!(" by operation \"{}\"", n.as_str()));
            errors.push(
                format!("Variable \"${}\" is not defined{op_suffix}.", usage.name),
                usage.span,
            );
            continue;
        };
        var_defs.as_mut_slice()[idx].1.1 = true;

        // 5.8.5 VariablesInAllowedPosition
        if let Some(location_ty) = usage.expected_type {
            let var_ty = TypeRef::from_ast(&var_def.ty);
            if schema.is_input_type(&var_ty) {
                if usage.is_one_of_field && !var_ty.is_non_null() {
                    errors.push(
                        format!(
                            "Variable \"${}\" is of type \"{var_ty}\" but must be non-nullable to be used for OneOf Input Object field.",
                            usage.name
                        ),
                        usage.span,
                    );
                } else if !is_variable_usage_allowed(
                    schema,
                    &var_ty,
                    var_def.default_value.as_ref(),
                    location_ty,
                    usage.has_location_default,
                ) {
                    errors.push(
                        format!(
                            "Variable \"${}\" of type \"{var_ty}\" used in position expecting type \"{location_ty}\".",
                            usage.name
                        ),
                        usage.span,
                    );
                }
            }
        }
    }

    // 5.8.4 NoUnusedVariables
    for vd in vds {
        let vname = vd.name.as_str();
        let is_used = var_defs.get(vname).is_some_and(|&(_, used)| used);
        if !is_used {
            let op_suffix = op
                .name
                .as_ref()
                .map_or_else(String::new, |n| format!(" in operation \"{}\"", n.as_str()));
            errors.push(
                format!("Variable \"${vname}\" is never used{op_suffix}."),
                vd.span,
            );
        }
    }
}

/// GraphQL spec Section 5.8.5 `IsVariableUsageAllowed`.
fn is_variable_usage_allowed(
    schema: &Schema,
    var_type: &TypeRef,
    var_default: Option<&ast::Value>,
    location_type: &TypeRef,
    has_location_default: bool,
) -> bool {
    if location_type.is_non_null() && !var_type.is_non_null() {
        let has_non_null_var_default =
            var_default.is_some_and(|v| !matches!(v.kind, ast::ValueKind::Null));
        if !has_non_null_var_default && !has_location_default {
            return false;
        }
        let nullable_location = location_type.nullable_type();
        return schema.is_subtype(var_type, nullable_location);
    }
    schema.is_subtype(var_type, location_type)
}

pub(crate) fn collect_value_var_usages<'a>(
    schema: &'a Schema,
    value: &'a ast::Value,
    expected_ty: Option<&'a TypeRef>,
    has_location_default: bool,
    is_one_of_field: bool,
    out: &mut Vec<VarUsage<'a>>,
) {
    match &value.kind {
        ast::ValueKind::Variable(name) => {
            out.push(VarUsage {
                name: name.as_str(),
                span: value.span,
                expected_type: expected_ty,
                has_location_default,
                is_one_of_field,
            });
        }
        ast::ValueKind::List(items) => {
            let item_ty = expected_ty.and_then(|ty| match ty.nullable_type() {
                TypeRef::List(inner) => Some(inner.as_ref()),
                _ => None,
            });
            for item in items {
                collect_value_var_usages(schema, item, item_ty, false, false, out);
            }
        }
        ast::ValueKind::Object(fields) => {
            let input_obj = expected_ty.and_then(|ty| match ty.nullable_type() {
                TypeRef::Named(name) => schema.type_def(name).and_then(TypeDef::as_input_object),
                _ => None,
            });
            let is_one_of = input_obj.is_some_and(|io| io.is_one_of);
            for f in fields {
                let fdef = input_obj.and_then(|io| io.fields.get(f.name.as_str()));
                let fty = fdef.map(|d| &d.ty);
                let f_default = fdef
                    .is_some_and(|d| d.default_value.is_some() || d.default_value_ast.is_some());
                collect_value_var_usages(schema, &f.value, fty, f_default, is_one_of, out);
            }
        }
        _ => {}
    }
}
