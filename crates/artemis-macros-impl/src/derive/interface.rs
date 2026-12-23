//! `#[derive(Interface)]`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use syn::meta::ParseNestedMeta;
use syn::spanned::Spanned;
use syn::{Expr, LitStr, Type};

use super::attrs::{
    fallback, finish_errors, load_schema_source, parse_member_variants, sdl_type, skip_meta_rest,
};
use super::shared::{
    ABSTRACT_FALLBACK_TRAITS, emit_abstract_derive_impls, emit_graphql_type_name_call,
    parse_abstract_container_attrs, parse_abstract_enum,
};
use crate::check;
use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    ArgDefault, DirectiveMask, Directives, MetaPath, emit_fed_imports_slice, emit_name_nodes_vec,
    emit_opt_str, emit_type_fn, emit_vec_or_empty, extract_doc_comment, push_syn_err,
};
use crate::names::did_you_mean;
use crate::sdl::{Kind, Schema, TypeInfo};
use crate::types::Shape;

// ---------------------------------------------------------------------------
// Interface
// ---------------------------------------------------------------------------

struct InterfaceArg {
    name: String,
    name_span: Span,
    ty: Type,
    desc: Option<String>,
    default: Option<ArgDefault>,
    directives: Directives,
}

struct InterfaceField {
    name: String,
    name_span: Span,
    ty: Type,
    desc: Option<String>,
    args: Vec<InterfaceArg>,
    directives: Directives,
}

/// Parse common `name`, `ty`, and `desc` entries inside `field(...)` or
/// `arg(...)` nested meta. Returns `Ok(true)` if handled.
fn parse_name_ty_desc(
    nested: &ParseNestedMeta<'_>,
    name: &mut Option<LitStr>,
    ty: &mut Option<Type>,
    desc: &mut Option<String>,
    errors: &mut Errors,
) -> syn::Result<bool> {
    if nested.path.is_ident("name") {
        let s: LitStr = nested.value()?.parse()?;
        if name.is_some() {
            errors.spanned(&nested.path, "`name` cannot be specified more than once");
        } else {
            *name = Some(s);
        }
        Ok(true)
    } else if nested.path.is_ident("ty") {
        let s: LitStr = nested.value()?.parse()?;
        if ty.is_some() {
            errors.spanned(&nested.path, "`ty` cannot be specified more than once");
        } else {
            match s.parse() {
                Ok(parsed) => *ty = Some(parsed),
                Err(e) => push_syn_err(errors, e),
            }
        }
        Ok(true)
    } else if nested.path.is_ident("desc") {
        let s: LitStr = nested.value()?.parse()?;
        if desc.is_some() {
            errors.spanned(&nested.path, "`desc` cannot be specified more than once");
        } else {
            *desc = Some(s.value());
        }
        Ok(true)
    } else {
        Ok(false)
    }
}

fn parse_interface_arg(
    nested: &ParseNestedMeta<'_>,
    f_args: &mut Vec<InterfaceArg>,
    errors: &mut Errors,
) {
    let mut a_name: Option<LitStr> = None;
    let mut a_ty: Option<Type> = None;
    let mut a_desc: Option<String> = None;
    let mut a_default: Option<ArgDefault> = None;
    let mut a_dirs = Directives::default();

    if let Err(e) = nested.parse_nested_meta(|am| {
        if parse_name_ty_desc(&am, &mut a_name, &mut a_ty, &mut a_desc, errors)? {
            Ok(())
        } else if am.path.is_ident("default") {
            let expr: Expr = am.value()?.parse()?;
            if let Err(e) = ArgDefault::set_expr(&mut a_default, expr, am.path.span()) {
                push_syn_err(errors, e);
            }
            Ok(())
        } else if am.path.is_ident("default_sdl") {
            let lit: LitStr = am.value()?.parse()?;
            if let Err(e) = ArgDefault::set_sdl(&mut a_default, lit, am.path.span()) {
                push_syn_err(errors, e);
            }
            Ok(())
        } else if a_dirs.try_parse_meta_masked(&am, DirectiveMask::INPUT_VALUE)? {
            Ok(())
        } else {
            skip_meta_rest(&am);
            errors.spanned(&am.path, "unknown attribute inside `arg(...)`");
            Ok(())
        }
    }) {
        push_syn_err(errors, e);
    }

    if a_name.is_none() {
        errors.spanned(&nested.path, "`arg(...)` requires `name = \"...\"`");
    }
    if a_ty.is_none() {
        errors.spanned(&nested.path, "`arg(...)` requires `ty = \"...\"`");
    }
    if let (Some(a_name), Some(a_ty)) = (a_name, a_ty) {
        let name = a_name.value();
        if f_args.iter().any(|prev| prev.name == name) {
            errors.at(
                a_name.span(),
                format!("duplicate argument `{name}` on interface field"),
            );
        } else {
            f_args.push(InterfaceArg {
                name_span: a_name.span(),
                name,
                ty: a_ty,
                desc: a_desc,
                default: a_default,
                directives: a_dirs,
            });
        }
    }
}

fn parse_interface_field(
    meta: &ParseNestedMeta<'_>,
    iface_fields: &mut Vec<InterfaceField>,
    errors: &mut Errors,
) {
    let mut f_name: Option<LitStr> = None;
    let mut f_ty: Option<Type> = None;
    let mut f_desc: Option<String> = None;
    let mut f_args: Vec<InterfaceArg> = Vec::new();
    let mut f_dirs = Directives::default();

    if let Err(e) = meta.parse_nested_meta(|nested| {
        if parse_name_ty_desc(&nested, &mut f_name, &mut f_ty, &mut f_desc, errors)? {
            Ok(())
        } else if nested.path.is_ident("arg") {
            parse_interface_arg(&nested, &mut f_args, errors);
            Ok(())
        } else if f_dirs.try_parse_meta_masked(&nested, DirectiveMask::FIELD)? {
            Ok(())
        } else {
            skip_meta_rest(&nested);
            errors.spanned(&nested.path, "unknown attribute inside `field(...)`");
            Ok(())
        }
    }) {
        push_syn_err(errors, e);
    }

    if f_name.is_none() {
        errors.spanned(&meta.path, "`field(...)` requires `name = \"...\"`");
    }
    if f_ty.is_none() {
        errors.spanned(&meta.path, "`field(...)` requires `ty = \"...\"`");
    }
    if let (Some(f_name), Some(f_ty)) = (f_name, f_ty) {
        let name = f_name.value();
        if iface_fields.iter().any(|prev| prev.name == name) {
            errors.at(
                f_name.span(),
                format!("duplicate field `{name}` on `Interface`"),
            );
        } else {
            iface_fields.push(InterfaceField {
                name_span: f_name.span(),
                name,
                ty: f_ty,
                desc: f_desc,
                args: f_args,
                directives: f_dirs,
            });
        }
    }
}

fn check_interface_fields_sdl(
    schema: &Schema,
    info: &TypeInfo,
    type_name: &str,
    krate: CratePath<'_>,
    iface_fields: &[InterfaceField],
    errors: &mut Errors,
    sdl_asserts: &mut TokenStream,
) {
    for f in iface_fields {
        let Some(sdl_field) = info.field(&f.name) else {
            errors.at(
                f.name_span,
                format!(
                    "interface `{type_name}` has no field `{}`{}",
                    f.name,
                    did_you_mean(&f.name, info.fields.iter().map(|s| s.name.as_str()))
                ),
            );
            continue;
        };
        if let Err(err) = check::output(&schema.index, &sdl_field.ty, &Shape::of(&f.ty)) {
            errors.spanned(
                &f.ty,
                format!("interface field `{type_name}.{}`: {err}", f.name),
            );
        } else {
            let coord = format!("interface field `{type_name}.{}`", f.name);
            check::emit_output_assert(
                krate,
                &schema.index,
                sdl_field.ty.as_ast(),
                &f.ty,
                &coord,
                sdl_asserts,
            );
        }
        for arg in &f.args {
            match sdl_field.args.iter().find(|a| a.name == arg.name) {
                None => errors.at(
                    arg.name_span,
                    format!(
                        "interface field `{type_name}.{}` has no argument `{}`{}",
                        f.name,
                        arg.name,
                        did_you_mean(&arg.name, sdl_field.args.iter().map(|a| a.name.as_str()),)
                    ),
                ),
                Some(sdl_arg) => {
                    if let Err(err) = check::input(
                        &schema.index,
                        &sdl_arg.ty,
                        &Shape::of(&arg.ty),
                        sdl_arg.has_default || arg.default.is_some(),
                    ) {
                        errors.spanned(
                            &arg.ty,
                            format!(
                                "argument `{}` of interface field `{type_name}.{}`: {err}",
                                arg.name, f.name
                            ),
                        );
                    } else {
                        let coord = format!(
                            "argument `{}` of interface field `{type_name}.{}`",
                            arg.name, f.name
                        );
                        check::emit_input_assert(
                            krate,
                            &schema.index,
                            sdl_arg.ty.as_ast(),
                            &arg.ty,
                            &coord,
                            sdl_asserts,
                        );
                    }
                }
            }
        }
        for sdl_arg in sdl_field.args.iter().filter(|a| a.is_required()) {
            if !f.args.iter().any(|a| a.name == sdl_arg.name) {
                errors.at(
                    f.name_span,
                    format!(
                        "interface field `{type_name}.{}` has a required argument `{}: {}` missing from `field(...)`",
                        f.name, sdl_arg.name, sdl_arg.ty
                    ),
                );
            }
        }
    }
}

/// `#[derive(Interface)]`.
#[expect(clippy::too_many_lines)]
pub(crate) fn interface(item: TokenStream) -> TokenStream {
    let mut errors = Errors::default();
    let e = match parse_abstract_enum(item, "Interface", &mut errors) {
        Ok(e) => e,
        Err(ts) => return ts,
    };

    let mut implements: Vec<LitStr> = Vec::new();
    let mut iface_fields: Vec<InterfaceField> = Vec::new();

    let mut container = parse_abstract_container_attrs(
        &e.attrs,
        "Interface",
        DirectiveMask::INTERFACE,
        &mut errors,
        |meta, errors| {
            if meta.path.is_ident("implements") {
                let s: LitStr = meta.value()?.parse()?;
                implements.push(s);
                Ok(true)
            } else if meta.path.is_ident("field") {
                parse_interface_field(meta, &mut iface_fields, errors);
                Ok(true)
            } else {
                Ok(false)
            }
        },
    );

    let (type_name, name_span) = container.resolve_name(&e.ident);
    let schema_source = container.schema_source.take();
    let krate = container.krate();
    let container_desc = extract_doc_comment(&e.attrs);
    let members = parse_member_variants(&e, "Interface", &mut errors);

    let loaded = load_schema_source(schema_source, name_span, &mut errors);
    let mut sdl_asserts = TokenStream::new();
    if let Some(schema) = &loaded.schema
        && let Some(info) = sdl_type(
            schema,
            &type_name,
            name_span,
            Kind::Interface,
            "Interface",
            &mut errors,
        )
    {
        let implementors = schema.index.interface_implementors(&type_name);
        for m in &members {
            if !m.unchecked {
                check::emit_interface_member_assert(
                    krate,
                    &type_name,
                    &implementors,
                    &m.ident.to_string(),
                    m.inner_ty,
                    &mut sdl_asserts,
                );
            }
        }
        for imp_lit in &implements {
            let parent = imp_lit.value();
            if !info.interfaces.iter().any(|i| i == &parent) {
                errors.at(
                    imp_lit.span(),
                    format!("interface `{type_name}` does not implement `{parent}` in the schema"),
                );
            }
        }
        check_interface_fields_sdl(
            schema,
            info,
            &type_name,
            krate,
            &iface_fields,
            &mut errors,
            &mut sdl_asserts,
        );
    }

    let ident = &e.ident;
    // Nested `const _: ()` items cannot name `Self` (E0401).
    let sdl_asserts = check::replace_self(sdl_asserts, ident);
    if !errors.is_empty() {
        return finish_errors(
            &errors,
            fallback(krate, ident, &e.generics, ABSTRACT_FALLBACK_TRAITS),
        );
    }

    let meta = MetaPath::ServerSchema(krate);
    let mut fed_imports = Vec::new();
    container.directives.collect_fed_imports(&mut fed_imports);
    for f in &iface_fields {
        f.directives.collect_fed_imports(&mut fed_imports);
        for arg in &f.args {
            arg.directives.collect_fed_imports(&mut fed_imports);
        }
    }
    let register_body = lazy(|out| {
        let cs = Span::call_site();
        let has_members = members.iter().any(|m| !m.unchecked);
        let m = if !iface_fields.is_empty()
            || has_members
            || !implements.is_empty()
            || !container.directives.items.is_empty()
        {
            meta.emit_use_alias("__artemis_s", out)
        } else {
            meta
        };
        for f in &iface_fields {
            emit_type_fn(
                m,
                "register_output",
                &f.ty,
                Some("__artemis_registry"),
                true,
                out,
            );
            for a in &f.args {
                emit_type_fn(
                    m,
                    "register_input",
                    &a.ty,
                    Some("__artemis_registry"),
                    true,
                    out,
                );
            }
        }
        emit::ident(out, "__artemis_registry", cs);
        emit::punct(out, '.', Spacing::Alone, cs);
        emit::ident(out, "__register_interface_ast", cs);
        emit::group(out, Delimiter::Parenthesis, cs, |a| {
            emit::str_lit(a, &type_name, cs);
            emit::punct(a, ',', Spacing::Alone, cs);
            emit_opt_str(container_desc.as_deref(), a);
            emit::punct(a, ',', Spacing::Alone, cs);
            emit_name_nodes_vec(&implements, m, a);
            emit::punct(a, ',', Spacing::Alone, cs);
            container.directives.emit_ast_vec(m, a);
            emit::punct(a, ',', Spacing::Alone, cs);
            emit_vec_or_empty(iface_fields.is_empty(), a, |items| {
                for (i, f) in iface_fields.iter().enumerate() {
                    if i > 0 {
                        emit::punct(items, ',', Spacing::Alone, cs);
                    }
                    m.emit(items, cs);
                    emit::colon2(items, cs);
                    if f.desc.is_none() && f.args.is_empty() && f.directives.items.is_empty() {
                        emit::ident(items, "ast_simple_field", cs);
                        emit::group(items, Delimiter::Parenthesis, cs, |n| {
                            emit::str_lit(n, &f.name, cs);
                            emit::punct(n, ',', Spacing::Alone, cs);
                            emit_type_fn(m, "__output_ast_type", &f.ty, None, false, n);
                        });
                    } else if let Some(desc) = f.desc.as_deref()
                        && f.args.is_empty()
                        && f.directives.items.is_empty()
                    {
                        emit::ident(items, "ast_desc_field", cs);
                        emit::group(items, Delimiter::Parenthesis, cs, |n| {
                            emit::str_lit(n, &f.name, cs);
                            emit::punct(n, ',', Spacing::Alone, cs);
                            emit_type_fn(m, "__output_ast_type", &f.ty, None, false, n);
                            emit::punct(n, ',', Spacing::Alone, cs);
                            emit::str_lit(n, desc, cs);
                        });
                    } else {
                        let no_dirs = f.directives.items.is_empty();
                        emit::ident(
                            items,
                            if no_dirs {
                                "ast_field_plain"
                            } else {
                                "ast_field"
                            },
                            cs,
                        );
                        emit::group(items, Delimiter::Parenthesis, cs, |n| {
                            emit::str_lit(n, &f.name, cs);
                            emit::punct(n, ',', Spacing::Alone, cs);
                            emit_type_fn(m, "__output_ast_type", &f.ty, None, false, n);
                            emit::punct(n, ',', Spacing::Alone, cs);
                            emit_opt_str(f.desc.as_deref(), n);
                            emit::punct(n, ',', Spacing::Alone, cs);
                            emit_vec_or_empty(f.args.is_empty(), n, |arg_items| {
                                for (j, arg) in f.args.iter().enumerate() {
                                    if j > 0 {
                                        emit::punct(arg_items, ',', Spacing::Alone, cs);
                                    }
                                    m.emit(arg_items, cs);
                                    emit::colon2(arg_items, cs);
                                    if arg.desc.is_none()
                                        && arg.default.is_none()
                                        && arg.directives.items.is_empty()
                                    {
                                        emit::ident(arg_items, "ast_simple_input_value", cs);
                                        emit::group(arg_items, Delimiter::Parenthesis, cs, |an| {
                                            emit::str_lit(an, &arg.name, cs);
                                            emit::punct(an, ',', Spacing::Alone, cs);
                                            emit_type_fn(
                                                m,
                                                "__input_ast_type",
                                                &arg.ty,
                                                None,
                                                false,
                                                an,
                                            );
                                        });
                                    } else if let Some(def) = arg.default.as_ref()
                                        && arg.desc.is_none()
                                        && arg.directives.items.is_empty()
                                    {
                                        emit::ident(arg_items, "ast_input_value_default", cs);
                                        emit::group(arg_items, Delimiter::Parenthesis, cs, |an| {
                                            emit::str_lit(an, &arg.name, cs);
                                            emit::punct(an, ',', Spacing::Alone, cs);
                                            emit_type_fn(
                                                m,
                                                "__input_ast_type",
                                                &arg.ty,
                                                None,
                                                false,
                                                an,
                                            );
                                            emit::punct(an, ',', Spacing::Alone, cs);
                                            def.emit_ast_expr(m, krate, an);
                                        });
                                    } else {
                                        emit::ident(arg_items, "ast_input_value", cs);
                                        emit::group(arg_items, Delimiter::Parenthesis, cs, |an| {
                                            emit::str_lit(an, &arg.name, cs);
                                            emit::punct(an, ',', Spacing::Alone, cs);
                                            emit_type_fn(
                                                m,
                                                "__input_ast_type",
                                                &arg.ty,
                                                None,
                                                false,
                                                an,
                                            );
                                            emit::punct(an, ',', Spacing::Alone, cs);
                                            emit_opt_str(arg.desc.as_deref(), an);
                                            emit::punct(an, ',', Spacing::Alone, cs);
                                            ArgDefault::emit_opt_ast_expr(
                                                arg.default.as_ref(),
                                                m,
                                                krate,
                                                an,
                                            );
                                            emit::punct(an, ',', Spacing::Alone, cs);
                                            arg.directives.emit_ast_vec(m, an);
                                        });
                                    }
                                }
                            });
                            if !no_dirs {
                                emit::punct(n, ',', Spacing::Alone, cs);
                                f.directives.emit_ast_vec(m, n);
                            }
                        });
                    }
                }
            });
            emit::punct(a, ',', Spacing::Alone, cs);
            emit_fed_imports_slice(&fed_imports, a);
        });
        emit::punct(out, ';', Spacing::Alone, cs);
        for member in members.iter().filter(|m| !m.unchecked) {
            emit_type_fn(
                m,
                "register_output",
                member.inner_ty,
                Some("__artemis_registry"),
                true,
                out,
            );
            emit::ident(out, "__artemis_registry", cs);
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "__add_interface_impl_str", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::punct(a, '&', Spacing::Alone, cs);
                emit_graphql_type_name_call(member.inner_ty, m, a);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit::str_lit(a, &type_name, cs);
            });
            emit::punct(out, ';', Spacing::Alone, cs);
        }
    });

    emit_abstract_derive_impls(
        ident,
        &type_name,
        krate,
        meta,
        &members,
        &sdl_asserts,
        &register_body,
        &loaded,
    )
}
