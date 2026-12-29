//! Federation rules checked against the built schema: `@key`, `@requires`
//! and `@provides` field sets, unknown directives (federation v2), and
//! `@composeDirective`.

use std::collections::HashSet;
use std::fmt;

use artemis_core::{
    AppliedDirective, FieldDef, OrderedMap, Schema, TypeDef, Value, is_introspection_type,
};
use artemis_parser as ast;

use crate::error::{Diagnostic, DiagnosticCode};
use crate::field_set::{FederationValidationOptions, FieldSet, FieldSetUsage};
use crate::link::LINK_SPEC_IDENTITY;
use crate::metadata::{EntityType, SubgraphMetadata};
use crate::spec::{FEDERATION_SPEC_IDENTITY, FederationDirective};
use crate::transform::FnvBuildHasher;

const BUILTIN_DIRECTIVES: [&str; 5] = ["include", "skip", "deprecated", "specifiedBy", "oneOf"];

/// Lazily formatted diagnostic context for `@key`, `@requires`, and `@provides`.
enum FieldSetContext<'a> {
    Type(&'a str),
    Field(&'a str, &'a str),
}

impl fmt::Display for FieldSetContext<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Type(ty) => write!(f, "On type \"{ty}\""),
            Self::Field(ty, field) => write!(f, "On field \"{ty}.{field}\""),
        }
    }
}

/// Run every schema-level federation check.
pub(crate) fn validate_subgraph(
    schema: &Schema,
    metadata: &SubgraphMetadata,
    options: FederationValidationOptions,
) -> Vec<Diagnostic> {
    let mut out = Vec::new();
    let spec = &metadata.spec;
    let fed2 = spec.is_v2();
    let name_of = |d: FederationDirective| spec.directive_name(d).unwrap_or("");
    let external = name_of(FederationDirective::External);
    let requires = name_of(FederationDirective::Requires);
    let provides = name_of(FederationDirective::Provides);

    let has = |dirs: &[AppliedDirective], name: &str| {
        !name.is_empty() && dirs.iter().any(|d| d.name == name)
    };
    let is_external = |parent: &TypeDef, field: &FieldDef| {
        has(&field.directives, external)
            || parent
                .as_object()
                .is_some_and(|o| has(&o.directives, external))
    };

    for entity in metadata.entities.values() {
        let ctx = FieldSetContext::Type(&entity.name);
        for key in &entity.keys {
            key.fields.validate_into(
                schema,
                &entity.name,
                FieldSetUsage::Key,
                false,
                options,
                &is_external,
                None,
                &ctx,
                &mut out,
            );
        }
    }

    for (type_name, ty) in schema.types() {
        if is_introspection_type(type_name) {
            continue;
        }
        let Some(fields) = ty.fields() else {
            continue;
        };
        for (field_name, field) in fields {
            for dir in &field.directives {
                let usage = if dir.name == requires {
                    FieldSetUsage::Requires
                } else if dir.name == provides {
                    FieldSetUsage::Provides
                } else {
                    continue;
                };
                validate_field_set_directive(
                    schema,
                    type_name,
                    field_name,
                    field,
                    dir,
                    usage,
                    fed2,
                    options,
                    &is_external,
                    &metadata.entities,
                    &mut out,
                );
            }
        }
    }

    if fed2 {
        check_compose_directives(schema, metadata, &mut out);
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn validate_field_set_directive(
    schema: &Schema,
    type_name: &str,
    field_name: &str,
    field: &FieldDef,
    dir: &AppliedDirective,
    usage: FieldSetUsage,
    fed2: bool,
    options: FederationValidationOptions,
    is_external: &dyn Fn(&TypeDef, &FieldDef) -> bool,
    entities: &OrderedMap<String, EntityType>,
    out: &mut Vec<Diagnostic>,
) {
    let ctx = FieldSetContext::Field(type_name, field_name);
    let src = match field_set_argument(dir) {
        Ok(src) => src,
        Err(msg) => {
            out.push(Diagnostic::new(
                DiagnosticCode::InvalidDirectiveArgument,
                format!("{ctx}: {msg}"),
            ));
            return;
        }
    };
    let target = if usage == FieldSetUsage::Provides {
        let ret = field.ty.type_name();
        if !schema.type_def(ret).is_some_and(TypeDef::is_composite_type) {
            // Preserve exact diagnostic order: parse errors on `fields:`
            // are reported before `ProvidesOnNonObjectField`.
            if let Err(msg) = FieldSet::parse(src) {
                out.push(Diagnostic::new(
                    invalid_code(usage),
                    format!("{ctx}, for @{}: {msg}", dir.name),
                ));
                return;
            }
            out.push(Diagnostic::new(
                DiagnosticCode::ProvidesOnNonObjectField,
                format!(
                    "{ctx}: @{} cannot be used on a field of non-composite type \"{}\"",
                    dir.name, field.ty
                ),
            ));
            return;
        }
        ret
    } else {
        type_name
    };
    if FieldSet::try_validate_flat_str_into(
        src,
        schema,
        target,
        usage,
        fed2,
        options,
        is_external,
        &ctx,
        out,
    ) {
        return;
    }
    let fs = match FieldSet::parse(src) {
        Ok(fs) => fs,
        Err(msg) => {
            out.push(Diagnostic::new(
                invalid_code(usage),
                format!("{ctx}, for @{}: {msg}", dir.name),
            ));
            return;
        }
    };
    fs.validate_into(
        schema,
        target,
        usage,
        fed2,
        options,
        is_external,
        Some(entities),
        &ctx,
        out,
    );
}

const fn invalid_code(usage: FieldSetUsage) -> DiagnosticCode {
    match usage {
        FieldSetUsage::Key => DiagnosticCode::KeyInvalidFields,
        FieldSetUsage::Requires => DiagnosticCode::RequiresInvalidFields,
        FieldSetUsage::Provides => DiagnosticCode::ProvidesInvalidFields,
    }
}

fn field_set_argument(dir: &AppliedDirective) -> Result<&str, String> {
    match dir.arguments.get("fields") {
        Some(Value::String(s)) => Ok(s),
        Some(Value::SharedStr(s)) => Ok(s),
        Some(_) => Err(format!("@{}(fields:) must be a string", dir.name)),
        None => Err(format!(
            "@{} is missing its required \"fields\" argument",
            dir.name
        )),
    }
}

#[cold]
fn push_unknown_directive(
    metadata: &SubgraphMetadata,
    out: &mut Vec<Diagnostic>,
    dir_name: &str,
    location: fmt::Arguments<'_>,
) {
    let hint = metadata
        .spec
        .unimported_spec_directive(dir_name)
        .and_then(|d| metadata.spec.directive_name(d))
        .map(|local| {
            format!(
                " If you meant the federation directive, add \"@{dir_name}\" to the federation \
                 @link(import:) or use \"@{local}\"."
            )
        })
        .unwrap_or_default();
    out.push(Diagnostic::new(
        DiagnosticCode::UnknownDirective,
        format!("Unknown directive \"@{dir_name}\" on {location}.{hint}"),
    ));
}

/// Check applied directives in a transformed Federation v2 AST before `artemis-core`
/// builds the schema, so unimported federation directives get `DiagnosticCode::UnknownDirective`
/// with `@link(import:)` hints instead of a generic `InvalidSchema`.
#[allow(clippy::too_many_lines)]
pub(crate) fn check_unknown_directives_ast(
    doc: &ast::Document,
    metadata: &SubgraphMetadata,
    out: &mut Vec<Diagnostic>,
) {
    let mut declared: HashSet<&str, FnvBuildHasher> =
        HashSet::with_capacity_and_hasher(28, FnvBuildHasher);
    declared.extend(BUILTIN_DIRECTIVES);
    for def in &doc.definitions {
        if let ast::Definition::Directive(dd) = def {
            declared.insert(dd.name.as_str());
        }
    }

    let mut check_list = |dirs: &[ast::Directive], loc: fmt::Arguments<'_>| {
        for d in dirs {
            let name = d.name.as_str();
            if !declared.contains(name) {
                push_unknown_directive(metadata, out, name, loc);
            }
        }
    };

    for def in &doc.definitions {
        match def {
            ast::Definition::Schema(sd) => {
                check_list(&sd.directives, format_args!("the schema"));
            }
            ast::Definition::SchemaExtension(ext) => {
                check_list(&ext.directives, format_args!("the schema"));
            }
            ast::Definition::Type(td) => {
                let type_name = td.name().as_str();
                match td {
                    ast::TypeDefinition::Scalar(t) => {
                        check_list(&t.directives, format_args!("scalar \"{type_name}\""));
                    }
                    ast::TypeDefinition::Object(t) => {
                        check_list(&t.directives, format_args!("type \"{type_name}\""));
                        for f in &t.fields {
                            let fname = f.name.as_str();
                            check_list(
                                &f.directives,
                                format_args!("field \"{type_name}.{fname}\""),
                            );
                            for a in &f.arguments {
                                let aname = a.name.as_str();
                                check_list(
                                    &a.directives,
                                    format_args!("argument \"{type_name}.{fname}({aname}:)\""),
                                );
                            }
                        }
                    }
                    ast::TypeDefinition::Interface(t) => {
                        check_list(&t.directives, format_args!("interface \"{type_name}\""));
                        for f in &t.fields {
                            let fname = f.name.as_str();
                            check_list(
                                &f.directives,
                                format_args!("field \"{type_name}.{fname}\""),
                            );
                            for a in &f.arguments {
                                let aname = a.name.as_str();
                                check_list(
                                    &a.directives,
                                    format_args!("argument \"{type_name}.{fname}({aname}:)\""),
                                );
                            }
                        }
                    }
                    ast::TypeDefinition::Union(t) => {
                        check_list(&t.directives, format_args!("union \"{type_name}\""));
                    }
                    ast::TypeDefinition::Enum(t) => {
                        check_list(&t.directives, format_args!("enum \"{type_name}\""));
                        for v in &t.values {
                            let vname = v.name.as_str();
                            check_list(
                                &v.directives,
                                format_args!("enum value \"{type_name}.{vname}\""),
                            );
                        }
                    }
                    ast::TypeDefinition::InputObject(t) => {
                        check_list(&t.directives, format_args!("input \"{type_name}\""));
                        for f in &t.fields {
                            let fname = f.name.as_str();
                            check_list(
                                &f.directives,
                                format_args!("input field \"{type_name}.{fname}\""),
                            );
                        }
                    }
                }
            }
            ast::Definition::TypeExtension(ext) => {
                let type_name = ext.name().as_str();
                match ext {
                    ast::TypeExtension::Scalar(t) => {
                        check_list(&t.directives, format_args!("scalar \"{type_name}\""));
                    }
                    ast::TypeExtension::Object(t) => {
                        check_list(&t.directives, format_args!("type \"{type_name}\""));
                        for f in &t.fields {
                            let fname = f.name.as_str();
                            check_list(
                                &f.directives,
                                format_args!("field \"{type_name}.{fname}\""),
                            );
                            for a in &f.arguments {
                                let aname = a.name.as_str();
                                check_list(
                                    &a.directives,
                                    format_args!("argument \"{type_name}.{fname}({aname}:)\""),
                                );
                            }
                        }
                    }
                    ast::TypeExtension::Interface(t) => {
                        check_list(&t.directives, format_args!("interface \"{type_name}\""));
                        for f in &t.fields {
                            let fname = f.name.as_str();
                            check_list(
                                &f.directives,
                                format_args!("field \"{type_name}.{fname}\""),
                            );
                            for a in &f.arguments {
                                let aname = a.name.as_str();
                                check_list(
                                    &a.directives,
                                    format_args!("argument \"{type_name}.{fname}({aname}:)\""),
                                );
                            }
                        }
                    }
                    ast::TypeExtension::Union(t) => {
                        check_list(&t.directives, format_args!("union \"{type_name}\""));
                    }
                    ast::TypeExtension::Enum(t) => {
                        check_list(&t.directives, format_args!("enum \"{type_name}\""));
                        for v in &t.values {
                            let vname = v.name.as_str();
                            check_list(
                                &v.directives,
                                format_args!("enum value \"{type_name}.{vname}\""),
                            );
                        }
                    }
                    ast::TypeExtension::InputObject(t) => {
                        check_list(&t.directives, format_args!("input \"{type_name}\""));
                        for f in &t.fields {
                            let fname = f.name.as_str();
                            check_list(
                                &f.directives,
                                format_args!("input field \"{type_name}.{fname}\""),
                            );
                        }
                    }
                }
            }
            ast::Definition::Directive(dd) => {
                let dname = dd.name.as_str();
                check_list(&dd.directives, format_args!("directive \"@{dname}\""));
                for a in &dd.arguments {
                    let aname = a.name.as_str();
                    check_list(
                        &a.directives,
                        format_args!("argument \"@{dname}({aname}:)\""),
                    );
                }
            }
            ast::Definition::DirectiveExtension(ext) => {
                let dname = ext.name.as_str();
                check_list(&ext.directives, format_args!("directive \"@{dname}\""));
            }
            ast::Definition::Operation(_) | ast::Definition::Fragment(_) => {}
        }
    }
}

fn check_compose_directives(
    schema: &Schema,
    metadata: &SubgraphMetadata,
    out: &mut Vec<Diagnostic>,
) {
    let Some(compose) = metadata
        .spec
        .directive_name(FederationDirective::ComposeDirective)
    else {
        return;
    };
    for dir in schema
        .applied_directives()
        .iter()
        .filter(|d| d.name == compose)
    {
        let err = |msg: String| Diagnostic::new(DiagnosticCode::DirectiveCompositionError, msg);
        let Some(name) = dir.arg_str("name") else {
            out.push(err(format!(
                "@{compose} requires a string \"name\" argument"
            )));
            continue;
        };
        let Some(bare) = name.strip_prefix('@') else {
            out.push(err(format!(
                "Argument to @{compose} \"{name}\" must have a leading \"@\""
            )));
            continue;
        };
        if schema.directive(bare).is_none() || BUILTIN_DIRECTIVES.contains(&bare) {
            out.push(err(format!(
                "Could not find matching directive definition for argument to @{compose} \"{name}\""
            )));
            continue;
        }
        if metadata.spec.directive_for_local_name(bare).is_some() {
            out.push(err(format!(
                "Directive \"{name}\" in @{compose} is a federation directive and cannot be composed"
            )));
            continue;
        }
        let imported = metadata.links.links.iter().any(|link| {
            link.url.identity != FEDERATION_SPEC_IDENTITY
                && link.url.identity != LINK_SPEC_IDENTITY
                && link
                    .imports
                    .iter()
                    .any(|imp| imp.is_directive() && imp.local_name() == name)
        });
        if !imported {
            out.push(err(format!(
                "Directive \"{name}\" in @{compose} must be imported through a @link to its own spec"
            )));
        }
    }
}
