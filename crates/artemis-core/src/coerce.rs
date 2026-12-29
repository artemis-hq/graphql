//! GraphQL value coercion for variables, arguments, input literals, scalars,
//! enums, input objects (`@oneOf` included), and serialized output results.

use std::fmt;
use std::sync::Arc;

use artemis_parser as ast;

use crate::error::{FieldError, GraphQLError, SourceLocation};
use crate::map::OrderedMap;
use crate::types::{InputValueDef, ScalarType, Schema, TypeDef, TypeRef, is_builtin_scalar};
use crate::value::Value;

/// Coerce raw runtime variable values against an operation's variable definitions
/// (GraphQL spec Section 6.1.2 `CoerceVariableValues`).
pub fn coerce_variable_values(
    schema: &Schema,
    operation: &ast::OperationDefinition,
    raw_variables: &OrderedMap<String, Value>,
    source: Option<&str>,
) -> Result<OrderedMap<String, Value>, Vec<GraphQLError>> {
    let mut coerced = OrderedMap::with_capacity(operation.variable_definitions.len());
    let mut errors = Vec::new();

    for var_def in &operation.variable_definitions {
        let var_name = var_def.name.as_str();
        let var_type = TypeRef::from_ast(&var_def.ty);

        if !schema.is_input_type(&var_type) {
            errors.push(
                GraphQLError::new(format!(
                    "Variable \"${var_name}\" expected value of type \"{var_type}\" which cannot be used as an input type."
                ))
                .with_span(source, var_def.ty.span()),
            );
            continue;
        }

        let Some(raw_val) = raw_variables.get_str(var_name) else {
            if let Some(default_ast) = &var_def.default_value {
                match coerce_ast_value(schema, default_ast, &var_type, &OrderedMap::new()) {
                    Ok(val) => {
                        coerced.insert(var_name.to_owned(), val);
                    }
                    Err(msg) => {
                        errors.push(
                            GraphQLError::new(format!(
                                "Variable \"${var_name}\" has invalid default value: {msg}"
                            ))
                            .with_span(source, default_ast.span),
                        );
                    }
                }
            } else if var_type.is_non_null() {
                errors.push(
                    GraphQLError::new(format!(
                        "Variable \"${var_name}\" of required type \"{var_type}\" was not provided."
                    ))
                    .with_span(source, var_def.span),
                );
            }
            continue;
        };
        if raw_val.is_null() {
            if var_type.is_non_null() {
                errors.push(
                    GraphQLError::new(format!(
                        "Variable \"${var_name}\" of non-null type \"{var_type}\" must not be null."
                    ))
                    .with_span(source, var_def.span),
                );
            } else {
                coerced.insert(var_name.to_owned(), Value::Null);
            }
            continue;
        }

        match coerce_input_value_inner(
            schema,
            raw_val,
            &var_type,
            CoercePath::Var(var_name),
            &mut |tname, fname| {
                Ok(schema
                    .type_def(tname)
                    .and_then(TypeDef::as_input_object)
                    .and_then(|io| io.fields.get(fname))
                    .and_then(|f| f.default_value.clone()))
            },
        ) {
            Ok(val) => {
                coerced.insert(var_name.to_owned(), val);
            }
            Err(errs) => {
                for msg in errs {
                    errors.push(
                        GraphQLError::new(format!(
                            "Variable \"${var_name}\" got invalid value: {msg}"
                        ))
                        .with_span(source, var_def.span),
                    );
                }
            }
        }
    }

    if errors.is_empty() {
        Ok(coerced)
    } else {
        Err(errors)
    }
}

/// Coerce field or directive arguments against their schema [`InputValueDef`]s
/// (GraphQL spec Section 6.4.1 `CoerceArgumentValues`).
pub fn coerce_argument_values(
    schema: &Schema,
    arg_defs: &OrderedMap<String, InputValueDef>,
    arg_nodes: &[ast::Argument],
    variables: &OrderedMap<String, Value>,
    source: Option<&str>,
) -> Result<OrderedMap<String, Value>, Box<GraphQLError>> {
    if arg_defs.is_empty() {
        return Ok(OrderedMap::new());
    }

    let mut coerced = OrderedMap::with_capacity(arg_defs.len());

    for (arg_name, arg_def) in arg_defs {
        let arg_node = arg_nodes.iter().find(|a| a.name.as_str() == arg_name);
        let location = |span: ast::Span| source.map(|s| SourceLocation::from_span(s, span));

        match arg_node {
            None => {
                if let Some(default_val) = &arg_def.default_value {
                    coerced.push_unique(arg_name.clone(), default_val.clone());
                } else if arg_def.ty.is_non_null() {
                    return Err(Box::new(GraphQLError::new(format!(
                        "Argument \"{arg_name}\" of required type \"{}\" was not provided.",
                        arg_def.ty
                    ))));
                }
            }
            Some(node) => match &node.value.kind {
                ast::ValueKind::Variable(var_name) => {
                    let vname = var_name.as_str();
                    if let Some(val) = variables.get_str(vname) {
                        if val.is_null() && arg_def.ty.is_non_null() {
                            let mut err = GraphQLError::new(format!(
                                "Argument \"{arg_name}\" of non-null type \"{}\" must not be null.",
                                arg_def.ty
                            ));
                            if let Some(loc) = location(node.value.span) {
                                err = err.with_location(loc);
                            }
                            return Err(Box::new(err));
                        }
                        coerced.push_unique(arg_name.clone(), val.clone());
                    } else if let Some(default_val) = &arg_def.default_value {
                        coerced.push_unique(arg_name.clone(), default_val.clone());
                    } else if arg_def.ty.is_non_null() {
                        let mut err = GraphQLError::new(format!(
                            "Argument \"{arg_name}\" of required type \"{}\" was provided the variable \"${vname}\" which was not provided a runtime value.",
                            arg_def.ty
                        ));
                        if let Some(loc) = location(node.value.span) {
                            err = err.with_location(loc);
                        }
                        return Err(Box::new(err));
                    }
                }
                ast::ValueKind::Null => {
                    if arg_def.ty.is_non_null() {
                        let mut err = GraphQLError::new(format!(
                            "Argument \"{arg_name}\" of non-null type \"{}\" must not be null.",
                            arg_def.ty
                        ));
                        if let Some(loc) = location(node.value.span) {
                            err = err.with_location(loc);
                        }
                        return Err(Box::new(err));
                    }
                    coerced.push_unique(arg_name.clone(), Value::Null);
                }
                _ => match coerce_ast_value(schema, &node.value, &arg_def.ty, variables) {
                    Ok(val) => {
                        coerced.push_unique(arg_name.clone(), val);
                    }
                    Err(msg) => {
                        let mut err = GraphQLError::new(format!(
                            "Argument \"{arg_name}\" has invalid value: {msg}"
                        ));
                        if let Some(loc) = location(node.value.span) {
                            err = err.with_location(loc);
                        }
                        return Err(Box::new(err));
                    }
                },
            },
        }
    }

    Ok(coerced)
}

/// Coerce an external runtime [`Value`] (e.g. JSON variable) against an input [`TypeRef`].
pub fn coerce_input_value(
    schema: &Schema,
    value: &Value,
    ty: &TypeRef,
    path: &str,
) -> Result<Value, Vec<String>> {
    coerce_input_value_with_default_resolver(schema, value, ty, path, &mut |tname, fname| {
        Ok(schema
            .type_def(tname)
            .and_then(TypeDef::as_input_object)
            .and_then(|io| io.fields.get(fname))
            .and_then(|f| f.default_value.clone()))
    })
}

/// Zero-allocation error path node formatted lazily only when coercion fails.
#[derive(Clone, Copy)]
enum CoercePath<'a> {
    Root(&'a str),
    Var(&'a str),
    Index(&'a Self, usize),
    Field(&'a Self, &'a str),
}

impl fmt::Display for CoercePath<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Root(s) => f.write_str(s),
            Self::Var(name) => write!(f, "${name}"),
            Self::Index(parent, idx) => write!(f, "{parent}[{idx}]"),
            Self::Field(parent, name) => write!(f, "{parent}.{name}"),
        }
    }
}

/// Internal variant of [`coerce_input_value`] that resolves omitted input object
/// field defaults through `resolve_default` (used by `schema_builder` for
/// cycle-checked topological default coercion).
pub(crate) fn coerce_input_value_with_default_resolver<F>(
    schema: &Schema,
    value: &Value,
    ty: &TypeRef,
    path: &str,
    resolve_default: &mut F,
) -> Result<Value, Vec<String>>
where
    F: FnMut(&str, &str) -> Result<Option<Value>, String>,
{
    coerce_input_value_inner(schema, value, ty, CoercePath::Root(path), resolve_default)
}

#[allow(clippy::too_many_lines)]
fn coerce_input_value_inner<F>(
    schema: &Schema,
    value: &Value,
    ty: &TypeRef,
    path: CoercePath<'_>,
    resolve_default: &mut F,
) -> Result<Value, Vec<String>>
where
    F: FnMut(&str, &str) -> Result<Option<Value>, String>,
{
    match ty {
        TypeRef::NonNull(inner) => {
            if value.is_null() {
                return Err(vec![format!(
                    "Expected non-nullable type \"{ty}\" not to be null at {path}."
                )]);
            }
            coerce_input_value_inner(schema, value, inner, path, resolve_default)
        }
        TypeRef::List(inner) => {
            if value.is_null() {
                return Ok(Value::Null);
            }
            match value {
                Value::List(items) => {
                    // Fast path for lists of scalars (`[Scalar]` / `[Scalar!]`, e.g. `[_Any!]!`):
                    // resolve the scalar type definition once before the loop instead of per item.
                    let item_non_null = inner.is_non_null();
                    if let TypeRef::Named(scalar_name) = inner.nullable_type()
                        && let Some(TypeDef::Scalar(scalar)) = schema.type_def(scalar_name)
                    {
                        let mut out = Vec::with_capacity(items.len());
                        let mut errors = Vec::new();
                        for (i, item) in items.iter().enumerate() {
                            if item.is_null() {
                                if item_non_null {
                                    let item_path = CoercePath::Index(&path, i);
                                    errors.push(format!(
                                        "Expected non-nullable type \"{inner}\" not to be null at {item_path}."
                                    ));
                                } else {
                                    out.push(Value::Null);
                                }
                                continue;
                            }
                            match coerce_scalar_input(scalar, item) {
                                Ok(v) => out.push(v),
                                Err(e) => {
                                    let item_path = CoercePath::Index(&path, i);
                                    errors.push(format!("{} at {item_path}.", e.message));
                                }
                            }
                        }
                        return if errors.is_empty() {
                            Ok(Value::List(out))
                        } else {
                            Err(errors)
                        };
                    }

                    let mut out = Vec::with_capacity(items.len());
                    let mut errors = Vec::new();
                    for (i, item) in items.iter().enumerate() {
                        match coerce_input_value_inner(
                            schema,
                            item,
                            inner,
                            CoercePath::Index(&path, i),
                            resolve_default,
                        ) {
                            Ok(v) => out.push(v),
                            Err(mut e) => errors.append(&mut e),
                        }
                    }
                    if errors.is_empty() {
                        Ok(Value::List(out))
                    } else {
                        Err(errors)
                    }
                }
                single => {
                    // GraphQL spec Section 3.11: single item coerces to a 1-element list.
                    let coerced =
                        coerce_input_value_inner(schema, single, inner, path, resolve_default)?;
                    Ok(Value::List(vec![coerced]))
                }
            }
        }
        TypeRef::Named(name) => {
            if value.is_null() {
                return Ok(Value::Null);
            }
            let Some(type_def) = schema.type_def(name) else {
                return Err(vec![format!("Unknown input type \"{name}\" at {path}.")]);
            };
            match type_def {
                TypeDef::Scalar(scalar) => coerce_scalar_input(scalar, value)
                    .map_err(|e| vec![format!("{} at {path}.", e.message)]),
                TypeDef::Enum(enum_ty) => match value.as_str() {
                    Some(s) => {
                        if enum_ty.values.contains_str(s) {
                            Ok(Value::Enum(s.to_owned()))
                        } else {
                            Err(vec![format!(
                                "Value \"{s}\" does not exist in \"{}\" enum at {path}.",
                                enum_ty.name
                            )])
                        }
                    }
                    None => Err(vec![format!(
                        "Enum \"{}\" cannot represent non-string value at {path}.",
                        enum_ty.name
                    )]),
                },
                TypeDef::InputObject(input_obj) => {
                    let Some(obj) = value.as_object() else {
                        return Err(vec![format!(
                            "Expected type \"{}\" to be an object at {path}.",
                            input_obj.name
                        )]);
                    };
                    let mut errors = Vec::new();
                    for (k, _) in obj {
                        if !input_obj.fields.contains_str(k) {
                            errors.push(format!(
                                "Field \"{k}\" is not defined by type \"{}\" at {path}.",
                                input_obj.name
                            ));
                        }
                    }
                    let coerced_map = if input_obj.fields.len() <= crate::map::INDEX_THRESHOLD {
                        let mut staged: [Option<(String, Value)>; crate::map::INDEX_THRESHOLD] =
                            std::array::from_fn(|_| None);
                        let mut count = 0usize;
                        for (fname, fdef) in &input_obj.fields {
                            match obj.get_str(fname) {
                                None => match resolve_default(&input_obj.name, fname) {
                                    Ok(Some(default_val)) => {
                                        staged[count] = Some((fname.clone(), default_val));
                                        count += 1;
                                    }
                                    Ok(None) => {
                                        if fdef.ty.is_non_null() {
                                            errors.push(format!(
                                                "Field \"{fname}\" of required type \"{}\" was not provided at {path}.",
                                                fdef.ty
                                            ));
                                        }
                                    }
                                    Err(msg) => errors.push(msg),
                                },
                                Some(val) => {
                                    match coerce_input_value_inner(
                                        schema,
                                        val,
                                        &fdef.ty,
                                        CoercePath::Field(&path, fname),
                                        resolve_default,
                                    ) {
                                        Ok(coerced) => {
                                            staged[count] = Some((fname.clone(), coerced));
                                            count += 1;
                                        }
                                        Err(mut e) => errors.append(&mut e),
                                    }
                                }
                            }
                        }
                        if errors.is_empty() && count > 0 {
                            let data: Arc<[(String, Value)]> = staged[..count]
                                .iter_mut()
                                .map(|slot| slot.take().expect("staged[..count] populated"))
                                .collect();
                            Some(OrderedMap::from_shared_unique(data))
                        } else if errors.is_empty() {
                            Some(OrderedMap::new())
                        } else {
                            None
                        }
                    } else {
                        let mut out = OrderedMap::with_capacity(input_obj.fields.len());
                        for (fname, fdef) in &input_obj.fields {
                            match obj.get_str(fname) {
                                None => match resolve_default(&input_obj.name, fname) {
                                    Ok(Some(default_val)) => {
                                        out.push_unique(fname.clone(), default_val);
                                    }
                                    Ok(None) => {
                                        if fdef.ty.is_non_null() {
                                            errors.push(format!(
                                                "Field \"{fname}\" of required type \"{}\" was not provided at {path}.",
                                                fdef.ty
                                            ));
                                        }
                                    }
                                    Err(msg) => errors.push(msg),
                                },
                                Some(val) => {
                                    match coerce_input_value_inner(
                                        schema,
                                        val,
                                        &fdef.ty,
                                        CoercePath::Field(&path, fname),
                                        resolve_default,
                                    ) {
                                        Ok(coerced) => {
                                            out.push_unique(fname.clone(), coerced);
                                        }
                                        Err(mut e) => errors.append(&mut e),
                                    }
                                }
                            }
                        }
                        if errors.is_empty() { Some(out) } else { None }
                    };
                    if input_obj.is_one_of {
                        if obj.len() != 1 {
                            errors.push(format!(
                                "Exactly one key must be specified for OneOf type \"{}\" at {path}.",
                                input_obj.name
                            ));
                        } else if let Some((k, v)) = obj.iter().next()
                            && v.is_null()
                        {
                            errors.push(format!(
                                "Field \"{k}\" for OneOf type \"{}\" must be non-null at {path}.",
                                input_obj.name
                            ));
                        }
                    }
                    if errors.is_empty() {
                        Ok(Value::Object(
                            coerced_map.expect("populated when errors.is_empty()"),
                        ))
                    } else {
                        Err(errors)
                    }
                }
                _ => Err(vec![format!("Type \"{name}\" is not an input type.")]),
            }
        }
    }
}

/// Coerce an AST [`ast::Value`] (possibly containing variables) against an expected input [`TypeRef`].
pub fn coerce_ast_value(
    schema: &Schema,
    node: &ast::Value,
    ty: &TypeRef,
    variables: &OrderedMap<String, Value>,
) -> Result<Value, String> {
    coerce_ast_value_with_default_resolver(schema, node, ty, variables, &mut |tname, fname| {
        Ok(schema
            .type_def(tname)
            .and_then(TypeDef::as_input_object)
            .and_then(|io| io.fields.get(fname))
            .and_then(|f| f.default_value.clone()))
    })
}

/// Internal variant of [`coerce_ast_value`] that resolves omitted input object
/// field defaults through `resolve_default` (used by `schema_builder` for
/// cycle-checked topological default coercion).
#[allow(clippy::too_many_lines)]
pub(crate) fn coerce_ast_value_with_default_resolver<F>(
    schema: &Schema,
    node: &ast::Value,
    ty: &TypeRef,
    variables: &OrderedMap<String, Value>,
    resolve_default: &mut F,
) -> Result<Value, String>
where
    F: FnMut(&str, &str) -> Result<Option<Value>, String>,
{
    if let ast::ValueKind::Variable(var_name) = &node.kind {
        let vname = var_name.as_str();
        return match variables.get(vname) {
            Some(val) => {
                if val.is_null() && ty.is_non_null() {
                    Err(format!(
                        "Variable \"${vname}\" of value null cannot be used for non-null type \"{ty}\"."
                    ))
                } else {
                    Ok(val.clone())
                }
            }
            None => {
                if ty.is_non_null() {
                    Err(format!(
                        "Variable \"${vname}\" was not provided for non-null type \"{ty}\"."
                    ))
                } else {
                    Ok(Value::Null)
                }
            }
        };
    }

    match ty {
        TypeRef::NonNull(inner) => {
            if matches!(node.kind, ast::ValueKind::Null) {
                return Err(format!("Expected non-null type \"{ty}\", found null."));
            }
            coerce_ast_value_with_default_resolver(schema, node, inner, variables, resolve_default)
        }
        TypeRef::List(inner) => {
            if matches!(node.kind, ast::ValueKind::Null) {
                return Ok(Value::Null);
            }
            if let ast::ValueKind::List(items) = &node.kind {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    if let ast::ValueKind::Variable(vn) = &item.kind
                        && !variables.contains_key(vn.as_str())
                    {
                        if inner.is_non_null() {
                            return Err(format!(
                                "Variable \"${}\" was not provided for list item of type \"{inner}\".",
                                vn.as_str()
                            ));
                        }
                        out.push(Value::Null);
                        continue;
                    }
                    out.push(coerce_ast_value_with_default_resolver(
                        schema,
                        item,
                        inner,
                        variables,
                        resolve_default,
                    )?);
                }
                Ok(Value::List(out))
            } else {
                let single = coerce_ast_value_with_default_resolver(
                    schema,
                    node,
                    inner,
                    variables,
                    resolve_default,
                )?;
                Ok(Value::List(vec![single]))
            }
        }
        TypeRef::Named(name) => {
            if matches!(node.kind, ast::ValueKind::Null) {
                return Ok(Value::Null);
            }
            let Some(type_def) = schema.type_def(name) else {
                return Err(format!("Unknown input type \"{name}\"."));
            };
            match type_def {
                TypeDef::Scalar(scalar) => {
                    if scalar.coercer.is_none() && !is_builtin_scalar(&scalar.name) {
                        // Untyped custom scalar literals may embed variables (e.g. `{a: $x}`).
                        return value_from_ast_untyped(node, variables).ok_or_else(|| {
                            format!("Invalid literal for scalar \"{}\"", scalar.name)
                        });
                    }
                    coerce_scalar_literal(scalar, node).map_err(|e| e.message)
                }
                TypeDef::Enum(enum_ty) => match &node.kind {
                    ast::ValueKind::Enum(ev) => {
                        if enum_ty.values.contains_key(ev.as_str()) {
                            Ok(Value::Enum(ev.as_str().to_owned()))
                        } else {
                            Err(format!(
                                "Value \"{}\" does not exist in \"{}\" enum.",
                                ev.as_str(),
                                enum_ty.name
                            ))
                        }
                    }
                    _ => Err(format!("Expected enum value of type \"{}\".", enum_ty.name)),
                },
                TypeDef::InputObject(input_obj) => {
                    let ast::ValueKind::Object(ast_fields) = &node.kind else {
                        return Err(format!(
                            "Expected input object of type \"{}\".",
                            input_obj.name
                        ));
                    };
                    let mut provided_count = 0usize;
                    let mut provided_non_null_count = 0usize;
                    let mut out = OrderedMap::with_capacity(input_obj.fields.len());

                    for f in ast_fields {
                        if !input_obj.fields.contains_key(f.name.as_str()) {
                            return Err(format!(
                                "Field \"{}\" is not defined by type \"{}\".",
                                f.name.as_str(),
                                input_obj.name
                            ));
                        }
                    }

                    for (fname, fdef) in &input_obj.fields {
                        let ast_field = ast_fields.iter().find(|f| f.name.as_str() == fname);
                        match ast_field {
                            None => match resolve_default(&input_obj.name, fname)? {
                                Some(default_val) => {
                                    out.insert(fname.clone(), default_val);
                                }
                                None => {
                                    if fdef.ty.is_non_null() {
                                        return Err(format!(
                                            "Field \"{fname}\" of required type \"{}\" was not provided.",
                                            fdef.ty
                                        ));
                                    }
                                }
                            },
                            Some(af) => {
                                // Per spec: an omitted variable inside an input object field is treated
                                // as if the field were omitted (falling back to default if any).
                                if let ast::ValueKind::Variable(vn) = &af.value.kind
                                    && !variables.contains_key(vn.as_str())
                                {
                                    match resolve_default(&input_obj.name, fname)? {
                                        Some(default_val) => {
                                            out.insert(fname.clone(), default_val);
                                        }
                                        None => {
                                            if fdef.ty.is_non_null() {
                                                return Err(format!(
                                                    "Field \"{fname}\" of required type \"{}\" was not provided.",
                                                    fdef.ty
                                                ));
                                            }
                                        }
                                    }
                                    continue;
                                }
                                let coerced = coerce_ast_value_with_default_resolver(
                                    schema,
                                    &af.value,
                                    &fdef.ty,
                                    variables,
                                    resolve_default,
                                )?;
                                provided_count += 1;
                                if !coerced.is_null() {
                                    provided_non_null_count += 1;
                                }
                                out.insert(fname.clone(), coerced);
                            }
                        }
                    }

                    if input_obj.is_one_of && (provided_count != 1 || provided_non_null_count != 1)
                    {
                        return Err(format!(
                            "OneOf Input Object \"{}\" must specify exactly one non-null field.",
                            input_obj.name
                        ));
                    }

                    Ok(Value::Object(out))
                }
                _ => Err(format!("Type \"{name}\" is not an input type.")),
            }
        }
    }
}

/// Convert an AST value into an untyped [`Value`], substituting variable
/// references from `variables` (missing variables become `null`).
fn value_from_ast_untyped(
    node: &ast::Value,
    variables: &OrderedMap<String, Value>,
) -> Option<Value> {
    match &node.kind {
        ast::ValueKind::Variable(name) => {
            Some(variables.get(name.as_str()).cloned().unwrap_or(Value::Null))
        }
        ast::ValueKind::List(items) => items
            .iter()
            .map(|item| value_from_ast_untyped(item, variables))
            .collect::<Option<Vec<_>>>()
            .map(Value::List),
        ast::ValueKind::Object(fields) => {
            let mut map = OrderedMap::with_capacity(fields.len());
            for field in fields {
                map.insert(
                    field.name.as_str().to_owned(),
                    value_from_ast_untyped(&field.value, variables)?,
                );
            }
            Some(Value::Object(map))
        }
        _ => Value::from_const_ast(node),
    }
}

/// Return `true` if `node` contains a variable reference at any depth.
pub(crate) fn ast_contains_variable(node: &ast::Value) -> bool {
    match &node.kind {
        ast::ValueKind::Variable(_) => true,
        ast::ValueKind::List(items) => items.iter().any(ast_contains_variable),
        ast::ValueKind::Object(fields) => fields.iter().any(|f| ast_contains_variable(&f.value)),
        _ => false,
    }
}

/// Coerce an AST literal into a scalar [`Value`].
pub fn coerce_scalar_literal(scalar: &ScalarType, node: &ast::Value) -> Result<Value, FieldError> {
    if let Some(coercer) = &scalar.coercer {
        return coercer.parse_literal(node);
    }
    match scalar.name.as_str() {
        "Int" => match &node.kind {
            ast::ValueKind::Int(s) => {
                s.parse::<i32>()
                    .map(|i| Value::Int(i64::from(i)))
                    .map_err(|_| {
                        FieldError::new(format!(
                            "Int cannot represent non 32-bit signed integer value: {s}"
                        ))
                    })
            }
            _ => Err(FieldError::new("Int cannot represent non-integer value")),
        },
        "Float" => match &node.kind {
            ast::ValueKind::Float(s) | ast::ValueKind::Int(s) => s
                .parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .map(Value::Float)
                .ok_or_else(|| {
                    FieldError::new(format!("Float cannot represent non-finite value: {s}"))
                }),
            _ => Err(FieldError::new("Float cannot represent non-numeric value")),
        },
        "String" => match &node.kind {
            ast::ValueKind::String(s) => Ok(Value::String(s.value.as_str().to_owned())),
            _ => Err(FieldError::new(
                "String cannot represent a non-string value",
            )),
        },
        "Boolean" => match &node.kind {
            ast::ValueKind::Boolean(b) => Ok(Value::Boolean(*b)),
            _ => Err(FieldError::new(
                "Boolean cannot represent a non-boolean value",
            )),
        },
        "ID" => match &node.kind {
            ast::ValueKind::String(s) => Ok(Value::String(s.value.as_str().to_owned())),
            ast::ValueKind::Int(s) => Ok(Value::String(s.as_str().to_owned())),
            _ => Err(FieldError::new(
                "ID cannot represent a non-string and non-integer value",
            )),
        },
        _ => Value::from_const_ast(node).ok_or_else(|| {
            FieldError::new(format!("Invalid literal for scalar \"{}\"", scalar.name))
        }),
    }
}

/// Coerce a runtime input [`Value`] (from variables) into a scalar [`Value`].
pub fn coerce_scalar_input(scalar: &ScalarType, value: &Value) -> Result<Value, FieldError> {
    if let Some(coercer) = &scalar.coercer {
        return coercer.parse_value(value);
    }
    match scalar.name.as_str() {
        "Int" => match value {
            Value::Int(i) => i32::try_from(*i)
                .map(|v| Value::Int(i64::from(v)))
                .map_err(|_| {
                    FieldError::new(format!(
                        "Int cannot represent non 32-bit signed integer value: {i}"
                    ))
                }),
            // GraphQL §3.5: JSON does not distinguish integer and floating-point
            // numbers, so external numeric values with an empty fractional part
            // (e.g. `1.0`) are interpreted as integer input values.
            Value::Float(f) if f.is_finite() && f.fract() == 0.0 => {
                if *f >= f64::from(i32::MIN) && *f <= f64::from(i32::MAX) {
                    #[allow(clippy::cast_possible_truncation)]
                    Ok(Value::Int(*f as i64))
                } else {
                    Err(FieldError::new(format!(
                        "Int cannot represent non 32-bit signed integer value: {f}"
                    )))
                }
            }
            _ => Err(FieldError::new("Int cannot represent non-integer value")),
        },
        "Float" => match value {
            Value::Float(f) if f.is_finite() => Ok(Value::Float(*f)),
            #[allow(clippy::cast_precision_loss)]
            Value::Int(i) => Ok(Value::Float(*i as f64)),
            _ => Err(FieldError::new("Float cannot represent non-numeric value")),
        },
        "String" => match value {
            Value::String(s) => Ok(Value::String(s.clone())),
            Value::SharedStr(s) => Ok(Value::SharedStr(Arc::clone(s))),
            _ => Err(FieldError::new(
                "String cannot represent a non-string value",
            )),
        },
        "Boolean" => match value {
            Value::Boolean(b) => Ok(Value::Boolean(*b)),
            _ => Err(FieldError::new(
                "Boolean cannot represent a non-boolean value",
            )),
        },
        "ID" => match value {
            Value::String(s) => Ok(Value::String(s.clone())),
            Value::SharedStr(s) => Ok(Value::SharedStr(Arc::clone(s))),
            Value::Int(i) => Ok(Value::String(i.to_string())),
            // GraphQL §3.5: external numeric values with an empty fractional
            // part (e.g. JSON `1.0`, `1e21`) are integer input values, which
            // §3.5.5 coerces to `ID`.
            Value::Float(f) if f.is_finite() && f.fract() == 0.0 => {
                if *f == 0.0 {
                    Ok(Value::String("0".to_owned()))
                } else {
                    Ok(Value::String(f.to_string()))
                }
            }
            _ => Err(FieldError::new(
                "ID cannot represent a non-string and non-integer value",
            )),
        },
        _ => Ok(value.clone()),
    }
}

/// Serialize a resolver return value for a leaf type (Scalar or Enum) per GraphQL spec Section 6.4.4.
pub fn serialize_leaf_value(type_def: &TypeDef, value: &Value) -> Result<Value, FieldError> {
    match type_def {
        TypeDef::Scalar(scalar) => {
            if let Some(coercer) = &scalar.coercer {
                return coercer.serialize(value);
            }
            match scalar.name.as_str() {
                "Int" => {
                    match value {
                        Value::Int(i) => i32::try_from(*i)
                            .map(|v| Value::Int(i64::from(v)))
                            .map_err(|_| {
                                FieldError::new(format!(
                                    "Int cannot represent non 32-bit signed integer value: {i}"
                                ))
                            }),
                        Value::Boolean(b) => Ok(Value::Int(i64::from(*b))),
                        #[allow(clippy::cast_possible_truncation)]
                        Value::Float(f)
                            if f.is_finite()
                                && f.fract() == 0.0
                                && *f >= f64::from(i32::MIN)
                                && *f <= f64::from(i32::MAX) =>
                        {
                            Ok(Value::Int(*f as i64))
                        }
                        _ => Err(FieldError::new(format!(
                            "Int cannot represent non-integer value: {value}"
                        ))),
                    }
                }
                "Float" => match value {
                    Value::Float(f) if f.is_finite() => Ok(Value::Float(*f)),
                    #[allow(clippy::cast_precision_loss)]
                    Value::Int(i) => Ok(Value::Float(*i as f64)),
                    Value::Boolean(b) => Ok(Value::Float(if *b { 1.0 } else { 0.0 })),
                    _ => Err(FieldError::new(format!(
                        "Float cannot represent non-numeric value: {value}"
                    ))),
                },
                "String" => match value {
                    Value::String(s) | Value::Enum(s) => Ok(Value::String(s.clone())),
                    Value::SharedStr(s) => Ok(Value::SharedStr(Arc::clone(s))),
                    Value::Boolean(b) => Ok(Value::String(b.to_string())),
                    Value::Int(i) => Ok(Value::String(i.to_string())),
                    Value::Float(f) if f.is_finite() => Ok(Value::String(f.to_string())),
                    _ => Err(FieldError::new(format!(
                        "String cannot represent value: {value}"
                    ))),
                },
                "Boolean" => match value {
                    Value::Boolean(b) => Ok(Value::Boolean(*b)),
                    Value::Int(i) => Ok(Value::Boolean(*i != 0)),
                    _ => Err(FieldError::new(format!(
                        "Boolean cannot represent a non-boolean value: {value}"
                    ))),
                },
                "ID" => match value {
                    Value::String(s) | Value::Enum(s) => Ok(Value::String(s.clone())),
                    Value::SharedStr(s) => Ok(Value::SharedStr(Arc::clone(s))),
                    Value::Int(i) => Ok(Value::String(i.to_string())),
                    _ => Err(FieldError::new(format!(
                        "ID cannot represent value: {value}"
                    ))),
                },
                _ => Ok(value.clone()),
            }
        }
        TypeDef::Enum(enum_ty) => match value.as_str() {
            Some(s) => {
                if enum_ty.values.contains_key(s) {
                    Ok(Value::Enum(s.to_owned()))
                } else {
                    Err(FieldError::new(format!(
                        "Enum \"{}\" cannot represent value: \"{s}\"",
                        enum_ty.name
                    )))
                }
            }
            None => Err(FieldError::new(format!(
                "Enum \"{}\" cannot represent non-string value: {value}",
                enum_ty.name
            ))),
        },
        _ => Err(FieldError::new(format!(
            "Type \"{}\" is not a leaf type",
            type_def.name()
        ))),
    }
}

/// Owned variant of [`serialize_leaf_value`] that moves `String`/`Enum`/custom
/// values directly without an extra allocation/clone.
pub(crate) fn serialize_leaf_value_owned(
    type_def: &TypeDef,
    value: Value,
) -> Result<Value, FieldError> {
    match type_def {
        TypeDef::Scalar(scalar) => {
            if let Some(coercer) = &scalar.coercer {
                return coercer.serialize(&value);
            }
            match scalar.name.as_str() {
                "Int" => {
                    match value {
                        Value::Int(i) => i32::try_from(i)
                            .map(|v| Value::Int(i64::from(v)))
                            .map_err(|_| {
                                FieldError::new(format!(
                                    "Int cannot represent non 32-bit signed integer value: {i}"
                                ))
                            }),
                        Value::Boolean(b) => Ok(Value::Int(i64::from(b))),
                        #[allow(clippy::cast_possible_truncation)]
                        Value::Float(f)
                            if f.is_finite()
                                && f.fract() == 0.0
                                && f >= f64::from(i32::MIN)
                                && f <= f64::from(i32::MAX) =>
                        {
                            Ok(Value::Int(f as i64))
                        }
                        other => Err(FieldError::new(format!(
                            "Int cannot represent non-integer value: {other}"
                        ))),
                    }
                }
                "Float" => match value {
                    Value::Float(f) if f.is_finite() => Ok(Value::Float(f)),
                    #[allow(clippy::cast_precision_loss)]
                    Value::Int(i) => Ok(Value::Float(i as f64)),
                    Value::Boolean(b) => Ok(Value::Float(if b { 1.0 } else { 0.0 })),
                    other => Err(FieldError::new(format!(
                        "Float cannot represent non-numeric value: {other}"
                    ))),
                },
                "String" => match value {
                    Value::String(s) | Value::Enum(s) => Ok(Value::String(s)),
                    Value::SharedStr(s) => Ok(Value::SharedStr(s)),
                    Value::Boolean(b) => Ok(Value::String(b.to_string())),
                    Value::Int(i) => Ok(Value::String(i.to_string())),
                    Value::Float(f) if f.is_finite() => Ok(Value::String(f.to_string())),
                    other => Err(FieldError::new(format!(
                        "String cannot represent value: {other}"
                    ))),
                },
                "Boolean" => match value {
                    Value::Boolean(b) => Ok(Value::Boolean(b)),
                    Value::Int(i) => Ok(Value::Boolean(i != 0)),
                    other => Err(FieldError::new(format!(
                        "Boolean cannot represent a non-boolean value: {other}"
                    ))),
                },
                "ID" => match value {
                    Value::String(s) | Value::Enum(s) => Ok(Value::String(s)),
                    Value::SharedStr(s) => Ok(Value::SharedStr(s)),
                    Value::Int(i) => Ok(Value::String(i.to_string())),
                    other => Err(FieldError::new(format!(
                        "ID cannot represent value: {other}"
                    ))),
                },
                _ => Ok(value),
            }
        }
        TypeDef::Enum(enum_ty) => match value {
            Value::Enum(s) | Value::String(s) => {
                if enum_ty.values.contains_key(&s) {
                    Ok(Value::Enum(s))
                } else {
                    Err(FieldError::new(format!(
                        "Enum \"{}\" cannot represent value: \"{s}\"",
                        enum_ty.name
                    )))
                }
            }
            Value::SharedStr(s) => {
                if enum_ty.values.contains_key(s.as_ref()) {
                    Ok(Value::Enum((*s).to_owned()))
                } else {
                    Err(FieldError::new(format!(
                        "Enum \"{}\" cannot represent value: \"{s}\"",
                        enum_ty.name
                    )))
                }
            }
            other => Err(FieldError::new(format!(
                "Enum \"{}\" cannot represent non-string value: {other}",
                enum_ty.name
            ))),
        },
        _ => Err(FieldError::new(format!(
            "Type \"{}\" is not a leaf type",
            type_def.name()
        ))),
    }
}
