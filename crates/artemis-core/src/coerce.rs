//! GraphQL value coercion for variables, arguments, input literals, scalars,
//! enums, input objects (`@oneOf` included), and serialized output results.

use std::fmt;
use std::sync::Arc;

use artemis_parser as ast;

use crate::error::{FieldError, GraphQLError, SourceLocation};
use crate::map::OrderedMap;
use crate::types::{InputValueDef, ScalarType, Schema, TypeDef, TypeRef, is_builtin_scalar};
use crate::value::Value;

/// Internal coercion error carrying an optional boxed `extensions` map from
/// custom scalar [`FieldError`]s. Allocates nothing extra on the happy path or
/// when extensions are empty.
pub(crate) struct CoerceError {
    pub(crate) message: String,
    pub(crate) extensions: Option<Box<OrderedMap<String, Value>>>,
}

impl CoerceError {
    #[inline]
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            extensions: None,
        }
    }

    #[inline]
    fn from_field_error(err: FieldError, message: String) -> Self {
        let extensions = if err.extensions.is_empty() {
            None
        } else {
            Some(Box::new(err.extensions))
        };
        Self {
            message,
            extensions,
        }
    }

    #[inline]
    fn into_graphql_error(self, message: String) -> GraphQLError {
        let mut err = GraphQLError::new(message);
        if let Some(extensions) = self.extensions {
            err.extensions = *extensions;
        }
        err
    }
}

impl From<FieldError> for CoerceError {
    #[inline]
    fn from(err: FieldError) -> Self {
        let extensions = if err.extensions.is_empty() {
            None
        } else {
            Some(Box::new(err.extensions))
        };
        Self {
            message: err.message,
            extensions,
        }
    }
}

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
                match coerce_ast_value_inner(schema, default_ast, &var_type, &OrderedMap::new()) {
                    Ok(val) => {
                        coerced.insert(var_name.to_owned(), val);
                    }
                    Err(ce) => {
                        let msg = format!(
                            "Variable \"${var_name}\" has invalid default value: {}",
                            ce.message
                        );
                        errors.push(
                            ce.into_graphql_error(msg)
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
                for ce in errs {
                    let msg = format!("Variable \"${var_name}\" got invalid value: {}", ce.message);
                    errors.push(ce.into_graphql_error(msg).with_span(source, var_def.span));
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
                _ => match coerce_ast_value_inner(schema, &node.value, &arg_def.ty, variables) {
                    Ok(val) => {
                        coerced.push_unique(arg_name.clone(), val);
                    }
                    Err(ce) => {
                        let msg =
                            format!("Argument \"{arg_name}\" has invalid value: {}", ce.message);
                        let mut err = ce.into_graphql_error(msg);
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
        .map_err(|errs| errs.into_iter().map(|e| e.message).collect())
}

#[allow(clippy::too_many_lines)]
fn coerce_input_value_inner<F>(
    schema: &Schema,
    value: &Value,
    ty: &TypeRef,
    path: CoercePath<'_>,
    resolve_default: &mut F,
) -> Result<Value, Vec<CoerceError>>
where
    F: FnMut(&str, &str) -> Result<Option<Value>, String>,
{
    match ty {
        TypeRef::NonNull(inner) => {
            if value.is_null() {
                return Err(vec![CoerceError::new(format!(
                    "Expected non-nullable type \"{ty}\" not to be null at {path}."
                ))]);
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
                                    errors.push(CoerceError::new(format!(
                                        "Expected non-nullable type \"{inner}\" not to be null at {item_path}."
                                    )));
                                } else {
                                    out.push(Value::Null);
                                }
                                continue;
                            }
                            match coerce_scalar_input(scalar, item) {
                                Ok(v) => out.push(v),
                                Err(e) => {
                                    let item_path = CoercePath::Index(&path, i);
                                    let msg = format!("{} at {item_path}.", e.message);
                                    errors.push(CoerceError::from_field_error(e, msg));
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
                return Err(vec![CoerceError::new(format!(
                    "Unknown input type \"{name}\" at {path}."
                ))]);
            };
            match type_def {
                TypeDef::Scalar(scalar) => coerce_scalar_input(scalar, value).map_err(|e| {
                    let msg = format!("{} at {path}.", e.message);
                    vec![CoerceError::from_field_error(e, msg)]
                }),
                TypeDef::Enum(enum_ty) => match value.as_str() {
                    Some(s) => {
                        if enum_ty.values.contains_str(s) {
                            Ok(Value::Enum(s.to_owned()))
                        } else {
                            Err(vec![CoerceError::new(format!(
                                "Value \"{s}\" does not exist in \"{}\" enum at {path}.",
                                enum_ty.name
                            ))])
                        }
                    }
                    None => Err(vec![CoerceError::new(format!(
                        "Enum \"{}\" cannot represent non-string value at {path}.",
                        enum_ty.name
                    ))]),
                },
                TypeDef::InputObject(input_obj) => {
                    let Some(obj) = value.as_object() else {
                        return Err(vec![CoerceError::new(format!(
                            "Expected type \"{}\" to be an object at {path}.",
                            input_obj.name
                        ))]);
                    };
                    let mut errors = Vec::new();
                    for (k, _) in obj {
                        if !input_obj.fields.contains_str(k) {
                            errors.push(CoerceError::new(format!(
                                "Field \"{k}\" is not defined by type \"{}\" at {path}.",
                                input_obj.name
                            )));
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
                                            errors.push(CoerceError::new(format!(
                                                "Field \"{fname}\" of required type \"{}\" was not provided at {path}.",
                                                fdef.ty
                                            )));
                                        }
                                    }
                                    Err(msg) => errors.push(CoerceError::new(msg)),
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
                                            errors.push(CoerceError::new(format!(
                                                "Field \"{fname}\" of required type \"{}\" was not provided at {path}.",
                                                fdef.ty
                                            )));
                                        }
                                    }
                                    Err(msg) => errors.push(CoerceError::new(msg)),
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
                            errors.push(CoerceError::new(format!(
                                "Exactly one key must be specified for OneOf type \"{}\" at {path}.",
                                input_obj.name
                            )));
                        } else if let Some((k, v)) = obj.iter().next()
                            && v.is_null()
                        {
                            errors.push(CoerceError::new(format!(
                                "Field \"{k}\" for OneOf type \"{}\" must be non-null at {path}.",
                                input_obj.name
                            )));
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
                _ => Err(vec![CoerceError::new(format!(
                    "Type \"{name}\" is not an input type."
                ))]),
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
    coerce_ast_value_inner(schema, node, ty, variables).map_err(|e| e.message)
}

fn coerce_ast_value_inner(
    schema: &Schema,
    node: &ast::Value,
    ty: &TypeRef,
    variables: &OrderedMap<String, Value>,
) -> Result<Value, CoerceError> {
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
) -> Result<Value, CoerceError>
where
    F: FnMut(&str, &str) -> Result<Option<Value>, String>,
{
    if let ast::ValueKind::Variable(var_name) = &node.kind {
        let vname = var_name.as_str();
        return match variables.get(vname) {
            Some(val) => {
                if val.is_null() && ty.is_non_null() {
                    Err(CoerceError::new(format!(
                        "Variable \"${vname}\" of value null cannot be used for non-null type \"{ty}\"."
                    )))
                } else {
                    Ok(val.clone())
                }
            }
            None => {
                if ty.is_non_null() {
                    Err(CoerceError::new(format!(
                        "Variable \"${vname}\" was not provided for non-null type \"{ty}\"."
                    )))
                } else {
                    Ok(Value::Null)
                }
            }
        };
    }

    match ty {
        TypeRef::NonNull(inner) => {
            if matches!(node.kind, ast::ValueKind::Null) {
                return Err(CoerceError::new(format!(
                    "Expected non-null type \"{ty}\", found null."
                )));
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
                            return Err(CoerceError::new(format!(
                                "Variable \"${}\" was not provided for list item of type \"{inner}\".",
                                vn.as_str()
                            )));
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
                return Err(CoerceError::new(format!("Unknown input type \"{name}\".")));
            };
            match type_def {
                TypeDef::Scalar(scalar) => {
                    if scalar.coercer.is_none() && !is_builtin_scalar(&scalar.name) {
                        // Untyped custom scalar literals may embed variables (e.g. `{a: $x}`).
                        return value_from_ast_untyped(node, variables).ok_or_else(|| {
                            CoerceError::new(format!(
                                "Invalid literal for scalar \"{}\"",
                                scalar.name
                            ))
                        });
                    }
                    coerce_scalar_literal(scalar, node).map_err(CoerceError::from)
                }
                TypeDef::Enum(enum_ty) => match &node.kind {
                    ast::ValueKind::Enum(ev) => {
                        if enum_ty.values.contains_key(ev.as_str()) {
                            Ok(Value::Enum(ev.as_str().to_owned()))
                        } else {
                            Err(CoerceError::new(format!(
                                "Value \"{}\" does not exist in \"{}\" enum.",
                                ev.as_str(),
                                enum_ty.name
                            )))
                        }
                    }
                    _ => Err(CoerceError::new(format!(
                        "Expected enum value of type \"{}\".",
                        enum_ty.name
                    ))),
                },
                TypeDef::InputObject(input_obj) => {
                    let ast::ValueKind::Object(ast_fields) = &node.kind else {
                        return Err(CoerceError::new(format!(
                            "Expected input object of type \"{}\".",
                            input_obj.name
                        )));
                    };
                    let mut provided_count = 0usize;
                    let mut provided_non_null_count = 0usize;
                    let mut out = OrderedMap::with_capacity(input_obj.fields.len());

                    for f in ast_fields {
                        if !input_obj.fields.contains_key(f.name.as_str()) {
                            return Err(CoerceError::new(format!(
                                "Field \"{}\" is not defined by type \"{}\".",
                                f.name.as_str(),
                                input_obj.name
                            )));
                        }
                    }

                    for (fname, fdef) in &input_obj.fields {
                        let ast_field = ast_fields.iter().find(|f| f.name.as_str() == fname);
                        match ast_field {
                            None => match resolve_default(&input_obj.name, fname)
                                .map_err(CoerceError::new)?
                            {
                                Some(default_val) => {
                                    out.insert(fname.clone(), default_val);
                                }
                                None => {
                                    if fdef.ty.is_non_null() {
                                        return Err(CoerceError::new(format!(
                                            "Field \"{fname}\" of required type \"{}\" was not provided.",
                                            fdef.ty
                                        )));
                                    }
                                }
                            },
                            Some(af) => {
                                // Per spec: an omitted variable inside an input object field is treated
                                // as if the field were omitted (falling back to default if any).
                                if let ast::ValueKind::Variable(vn) = &af.value.kind
                                    && !variables.contains_key(vn.as_str())
                                {
                                    match resolve_default(&input_obj.name, fname)
                                        .map_err(CoerceError::new)?
                                    {
                                        Some(default_val) => {
                                            out.insert(fname.clone(), default_val);
                                        }
                                        None => {
                                            if fdef.ty.is_non_null() {
                                                return Err(CoerceError::new(format!(
                                                    "Field \"{fname}\" of required type \"{}\" was not provided.",
                                                    fdef.ty
                                                )));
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
                        return Err(CoerceError::new(format!(
                            "OneOf Input Object \"{}\" must specify exactly one non-null field.",
                            input_obj.name
                        )));
                    }

                    Ok(Value::Object(out))
                }
                _ => Err(CoerceError::new(format!(
                    "Type \"{name}\" is not an input type."
                ))),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema_builder::SchemaBuilder;
    use crate::types::ScalarCoercer;
    use crate::validation::validate_with_source;

    struct TaggedScalar;

    impl ScalarCoercer for TaggedScalar {
        fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
            Ok(value.clone())
        }

        fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
            match value.as_str() {
                Some("OK") => Ok(Value::String("OK".to_owned())),
                Some("EMPTY") => Err(FieldError::new("plain value rejection")),
                _ => Err(FieldError::new(format!("invalid value: {value}"))
                    .with_extension("code", Value::from("BAD_SCALAR_VALUE"))
                    .with_extension("source", Value::from("parse_value"))),
            }
        }

        fn parse_literal(&self, literal: &ast::Value) -> Result<Value, FieldError> {
            match &literal.kind {
                ast::ValueKind::String(s) if s.value.as_str() == "OK" => {
                    Ok(Value::String("OK".to_owned()))
                }
                ast::ValueKind::String(s) if s.value.as_str() == "EMPTY" => {
                    Err(FieldError::new("plain literal rejection"))
                }
                _ => Err(FieldError::new("invalid literal")
                    .with_extension("code", Value::from("BAD_SCALAR_LITERAL"))
                    .with_extension("source", Value::from("parse_literal"))),
            }
        }
    }

    fn tagged_schema() -> Schema {
        SchemaBuilder::new()
            .add_sdl(
                r"
                scalar Tagged
                directive @mark(tag: Tagged!) on FIELD | QUERY | FRAGMENT_DEFINITION | VARIABLE_DEFINITION
                input Inner { s: Tagged! }
                input Outer { inner: Inner! list: [Tagged!] }
                input WideInput {
                    f1: Int f2: Int f3: Int f4: Int f5: Int f6: Int f7: Int f8: Int
                    f9: Int f10: Int f11: Int f12: Int f13: Int f14: Int f15: Int f16: Int
                    f17: Tagged!
                }
                type Query {
                    one(x: Tagged!): String
                    many(xs: [Tagged!]!): String
                    nested(input: Outer!): String
                    wide(input: WideInput!): String
                    num(n: Int!): Int
                }
                ",
            )
            .scalar_coercer("Tagged", TaggedScalar)
            .build()
            .expect("valid schema")
    }

    fn parse_op(src: &str) -> (ast::Document, ast::OperationDefinition) {
        let parsed = artemis_parser::parse(src);
        assert!(parsed.errors.is_empty(), "{:?}", parsed.errors);
        let op = parsed
            .document
            .definitions
            .iter()
            .find_map(|d| match d {
                ast::Definition::Operation(op) => Some(op.clone()),
                _ => None,
            })
            .expect("operation");
        (parsed.document, op)
    }

    fn first_field(op: &ast::OperationDefinition) -> &ast::Field {
        match &op.selection_set.selections[0] {
            ast::Selection::Field(f) => f,
            other => panic!("expected field, got {other:?}"),
        }
    }

    fn assert_value_ext(err: &GraphQLError) {
        assert_eq!(
            err.extensions.get("code"),
            Some(&Value::from("BAD_SCALAR_VALUE")),
            "{err:?}"
        );
        assert_eq!(
            err.extensions.get("source"),
            Some(&Value::from("parse_value")),
            "{err:?}"
        );
    }

    fn assert_literal_ext(err: &GraphQLError) {
        assert_eq!(
            err.extensions.get("code"),
            Some(&Value::from("BAD_SCALAR_LITERAL")),
            "{err:?}"
        );
        assert_eq!(
            err.extensions.get("source"),
            Some(&Value::from("parse_literal")),
            "{err:?}"
        );
    }

    #[test]
    fn variable_coercion_preserves_scalar_extensions_across_scalars_lists_and_input_objects() {
        let schema = tagged_schema();

        // 1. Direct runtime variable ($x)
        let src = "query($x: Tagged!) { one(x: $x) }";
        let (_, op) = parse_op(src);
        let vars = OrderedMap::from_iter([("x".to_owned(), Value::from("BAD"))]);
        let errs = coerce_variable_values(&schema, &op, &vars, Some(src)).unwrap_err();
        assert_eq!(errs.len(), 1);
        assert!(errs[0].message.contains("invalid value"), "{:?}", errs[0]);
        assert_eq!(errs[0].locations.len(), 1);
        assert_value_ext(&errs[0]);

        // 2. List-of-scalars fast path ([Tagged!]!) with mixed valid, failing, null, and empty-ext items
        let src = "query($xs: [Tagged!]!) { many(xs: $xs) }";
        let (_, op) = parse_op(src);
        let vars = OrderedMap::from_iter([(
            "xs".to_owned(),
            Value::List(vec![
                Value::from("OK"),
                Value::from("BAD1"),
                Value::Null,
                Value::from("EMPTY"),
                Value::from("BAD2"),
            ]),
        )]);
        let errs = coerce_variable_values(&schema, &op, &vars, Some(src)).unwrap_err();
        assert_eq!(errs.len(), 4, "{errs:?}");
        assert!(errs[0].message.contains("$xs[1]"), "{:?}", errs[0]);
        assert_value_ext(&errs[0]);
        assert!(errs[1].message.contains("$xs[2]"), "{:?}", errs[1]);
        assert!(errs[1].extensions.is_empty(), "{:?}", errs[1]);
        assert!(errs[2].message.contains("$xs[3]"), "{:?}", errs[2]);
        assert!(errs[2].extensions.is_empty(), "{:?}", errs[2]);
        assert!(errs[3].message.contains("$xs[4]"), "{:?}", errs[3]);
        assert_value_ext(&errs[3]);

        // 3. Single item coerced into a 1-element list
        let vars = OrderedMap::from_iter([("xs".to_owned(), Value::from("BAD"))]);
        let errs = coerce_variable_values(&schema, &op, &vars, Some(src)).unwrap_err();
        assert_eq!(errs.len(), 1);
        assert_value_ext(&errs[0]);

        // 4. Nested input objects (small <= INDEX_THRESHOLD)
        let src = "query($in: Outer!) { nested(input: $in) }";
        let (_, op) = parse_op(src);
        let vars = OrderedMap::from_iter([(
            "in".to_owned(),
            Value::object([
                ("inner", Value::object([("s", Value::from("BAD"))])),
                ("list", Value::List(vec![Value::from("BAD2")])),
            ]),
        )]);
        let errs = coerce_variable_values(&schema, &op, &vars, Some(src)).unwrap_err();
        assert_eq!(errs.len(), 2, "{errs:?}");
        assert!(errs[0].message.contains("$in.inner.s"), "{:?}", errs[0]);
        assert_value_ext(&errs[0]);
        assert!(errs[1].message.contains("$in.list[0]"), "{:?}", errs[1]);
        assert_value_ext(&errs[1]);

        // 5. Wide input object (> INDEX_THRESHOLD branch)
        let src = "query($w: WideInput!) { wide(input: $w) }";
        let (_, op) = parse_op(src);
        let vars =
            OrderedMap::from_iter([("w".to_owned(), Value::object([("f17", Value::from("BAD"))]))]);
        let errs = coerce_variable_values(&schema, &op, &vars, Some(src)).unwrap_err();
        assert_eq!(errs.len(), 1, "{errs:?}");
        assert!(errs[0].message.contains("$w.f17"), "{:?}", errs[0]);
        assert_value_ext(&errs[0]);
    }

    #[test]
    fn literal_validation_and_coercion_preserve_scalar_extensions() {
        let schema = tagged_schema();
        let query_ty = schema.query_type();
        let empty_vars = OrderedMap::new();

        // 1. Inline argument literals (direct, list, nested input object)
        for (src, field_name) in [
            (r#"{ one(x: "BAD") }"#, "one"),
            (r#"{ many(xs: ["OK", "BAD"]) }"#, "many"),
            (r#"{ nested(input: { inner: { s: "BAD" } }) }"#, "nested"),
        ] {
            let (doc, op) = parse_op(src);
            let validation_errs = validate_with_source(&schema, &doc, Some(src));
            assert_eq!(validation_errs.len(), 1, "{src}: {validation_errs:?}");
            assert_eq!(validation_errs[0].message, "invalid literal");
            assert_eq!(validation_errs[0].locations.len(), 1);
            assert_literal_ext(&validation_errs[0]);

            let field = first_field(&op);
            let fdef = query_ty.fields.get(field_name).expect("field");
            let arg_err = coerce_argument_values(
                &schema,
                &fdef.arguments,
                &field.arguments,
                &empty_vars,
                Some(src),
            )
            .unwrap_err();
            assert!(arg_err.message.contains("invalid literal"), "{arg_err:?}");
            assert_eq!(arg_err.locations.len(), 1);
            assert_literal_ext(&arg_err);
        }

        // 2. Directive argument literals across directive locations
        for src in [
            r#"{ one(x: "OK") @mark(tag: "BAD") }"#,
            r#"query @mark(tag: "BAD") { one(x: "OK") }"#,
            r#"fragment F on Query @mark(tag: "BAD") { one(x: "OK") } query { ...F }"#,
            r#"query($x: Tagged = "OK" @mark(tag: "BAD")) { one(x: $x) }"#,
        ] {
            let (doc, _) = parse_op(src);
            let val_errs = validate_with_source(&schema, &doc, Some(src));
            assert_eq!(val_errs.len(), 1, "{src}: {val_errs:?}");
            assert_literal_ext(&val_errs[0]);
        }

        // Direct coerce_argument_values on a directive node
        let src = r#"{ one(x: "OK") @mark(tag: "BAD") }"#;
        let (_, op) = parse_op(src);
        let dir = &first_field(&op).directives[0];
        let dir_def = schema.directive("mark").expect("@mark");
        let dir_err = coerce_argument_values(
            &schema,
            &dir_def.arguments,
            &dir.arguments,
            &empty_vars,
            Some(src),
        )
        .unwrap_err();
        assert!(dir_err.message.contains("invalid literal"), "{dir_err:?}");
        assert_literal_ext(&dir_err);

        // 3. Variable default values (direct scalar and nested input object)
        for src in [
            r#"query($x: Tagged = "BAD") { one(x: $x) }"#,
            r#"query($in: Outer = { inner: { s: "BAD" } }) { nested(input: $in) }"#,
        ] {
            let (doc, op) = parse_op(src);
            let validation_errs = validate_with_source(&schema, &doc, Some(src));
            assert_eq!(validation_errs.len(), 1, "{src}: {validation_errs:?}");
            assert_literal_ext(&validation_errs[0]);

            let coercion_errs =
                coerce_variable_values(&schema, &op, &empty_vars, Some(src)).unwrap_err();
            assert_eq!(coercion_errs.len(), 1, "{src}: {coercion_errs:?}");
            assert!(
                coercion_errs[0]
                    .message
                    .contains("has invalid default value: invalid literal"),
                "{:?}",
                coercion_errs[0]
            );
            assert_literal_ext(&coercion_errs[0]);
        }
    }

    #[test]
    fn empty_extensions_and_public_coerce_apis_remain_unchanged() {
        let schema = tagged_schema();

        // Empty-extension custom scalar error produces no `extensions` key on the wire.
        let src = r#"{ one(x: "EMPTY") }"#;
        let (doc, op) = parse_op(src);
        let val_errs = validate_with_source(&schema, &doc, Some(src));
        assert_eq!(val_errs.len(), 1);
        assert!(val_errs[0].extensions.is_empty());
        assert!(
            !val_errs[0]
                .to_value()
                .to_json_string()
                .contains("extensions")
        );

        // Standard built-in scalar errors remain extension-free.
        let bad_int_src = r#"{ num(n: "not-an-int") }"#;
        let (bad_int_doc, _) = parse_op(bad_int_src);
        let bad_int_errs = validate_with_source(&schema, &bad_int_doc, Some(bad_int_src));
        assert_eq!(bad_int_errs.len(), 1);
        assert!(bad_int_errs[0].extensions.is_empty());
        assert!(
            !bad_int_errs[0]
                .to_value()
                .to_json_string()
                .contains("extensions")
        );

        // Public API signatures remain `Result<Value, Vec<String>>` and `Result<Value, String>`.
        let input_res: Result<Value, Vec<String>> = coerce_input_value(
            &schema,
            &Value::from("BAD"),
            &TypeRef::named("Tagged"),
            "$x",
        );
        assert_eq!(
            input_res.unwrap_err(),
            vec!["invalid value: \"BAD\" at $x.".to_owned()]
        );

        let lit = &first_field(&op).arguments[0].value;
        let ast_res: Result<Value, String> =
            coerce_ast_value(&schema, lit, &TypeRef::named("Tagged"), &OrderedMap::new());
        assert_eq!(ast_res.unwrap_err(), "plain literal rejection");
    }
}
