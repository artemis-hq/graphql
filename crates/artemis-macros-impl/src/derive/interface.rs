//! `#[derive(Interface)]`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::quote;
use syn::meta::ParseNestedMeta;
use syn::spanned::Spanned;
use syn::{Expr, LitStr, Type};

use super::attrs::{
    fallback, finish_errors, load_schema_source, parse_member_variants, parse_until_comma,
    sdl_type, skip_meta_rest,
};
use super::shared::{
    ABSTRACT_FALLBACK_TRAITS, emit_abstract_derive_impls, emit_graphql_type_name_call,
    parse_abstract_container_attrs, parse_abstract_enum,
};
use crate::check;
use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    ArgDefault, AttrEvent, AttrSlot, DirectiveMask, Directives, MetaPath, emit_implements_calls,
    emit_opt_desc, emit_type_fn, extract_doc_comment, push_syn_err,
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

fn parse_lit_str_or_recover(meta: &ParseNestedMeta<'_>, errors: &mut Errors) -> Option<LitStr> {
    match meta.value() {
        Ok(val) => match val.parse::<LitStr>() {
            Ok(s) => Some(s),
            Err(e) => {
                let _ = parse_until_comma(val);
                push_syn_err(errors, e);
                None
            }
        },
        Err(e) => {
            skip_meta_rest(meta);
            push_syn_err(errors, e);
            None
        }
    }
}

/// Parse common `name`, `ty`, and `desc` entries inside `field(...)` or
/// `arg(...)` nested meta. Returns `true` if handled.
fn parse_name_ty_desc(
    nested: &ParseNestedMeta<'_>,
    name: &mut AttrSlot<LitStr>,
    ty: &mut AttrSlot<Type>,
    desc: &mut AttrSlot<String>,
    errors: &mut Errors,
) -> bool {
    if nested.path.is_ident("name") {
        if name.is_unset() {
            let event = match parse_lit_str_or_recover(nested, errors) {
                Some(s) => AttrEvent::Valid(s),
                None => AttrEvent::Invalid,
            };
            name.apply(
                event,
                nested.path.span(),
                "`name` cannot be specified more than once",
                errors,
            );
        } else {
            skip_meta_rest(nested);
            name.apply(
                AttrEvent::Invalid,
                nested.path.span(),
                "`name` cannot be specified more than once",
                errors,
            );
        }
        true
    } else if nested.path.is_ident("ty") {
        if ty.is_unset() {
            let event = match parse_lit_str_or_recover(nested, errors) {
                Some(s) => match s.parse() {
                    Ok(parsed) => AttrEvent::Valid(parsed),
                    Err(e) => {
                        push_syn_err(errors, e);
                        AttrEvent::Invalid
                    }
                },
                None => AttrEvent::Invalid,
            };
            ty.apply(
                event,
                nested.path.span(),
                "`ty` cannot be specified more than once",
                errors,
            );
        } else {
            skip_meta_rest(nested);
            ty.apply(
                AttrEvent::Invalid,
                nested.path.span(),
                "`ty` cannot be specified more than once",
                errors,
            );
        }
        true
    } else if nested.path.is_ident("desc") {
        if desc.is_unset() {
            let event = match parse_lit_str_or_recover(nested, errors) {
                Some(s) => AttrEvent::Valid(s.value()),
                None => AttrEvent::Invalid,
            };
            desc.apply(
                event,
                nested.path.span(),
                "`desc` cannot be specified more than once",
                errors,
            );
        } else {
            skip_meta_rest(nested);
            desc.apply(
                AttrEvent::Invalid,
                nested.path.span(),
                "`desc` cannot be specified more than once",
                errors,
            );
        }
        true
    } else {
        false
    }
}

fn parse_interface_arg(
    nested: &ParseNestedMeta<'_>,
    f_args: &mut Vec<InterfaceArg>,
    errors: &mut Errors,
) {
    let mut a_name: AttrSlot<LitStr> = AttrSlot::Unset;
    let mut a_ty: AttrSlot<Type> = AttrSlot::Unset;
    let mut a_desc: AttrSlot<String> = AttrSlot::Unset;
    let mut a_default: Option<ArgDefault> = None;
    let mut a_dirs = Directives::default();

    if let Err(e) = nested.parse_nested_meta(|am| {
        if parse_name_ty_desc(&am, &mut a_name, &mut a_ty, &mut a_desc, errors) {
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

    if a_name.is_unset() {
        errors.spanned(&nested.path, "`arg(...)` requires `name = \"...\"`");
    }
    if a_ty.is_unset() {
        errors.spanned(&nested.path, "`arg(...)` requires `ty = \"...\"`");
    }
    if let (AttrSlot::Valid(a_name), AttrSlot::Valid(a_ty)) = (a_name, a_ty) {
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
                desc: a_desc.take_valid(),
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
    let mut f_name: AttrSlot<LitStr> = AttrSlot::Unset;
    let mut f_ty: AttrSlot<Type> = AttrSlot::Unset;
    let mut f_desc: AttrSlot<String> = AttrSlot::Unset;
    let mut f_args: Vec<InterfaceArg> = Vec::new();
    let mut f_dirs = Directives::default();

    if let Err(e) = meta.parse_nested_meta(|nested| {
        if parse_name_ty_desc(&nested, &mut f_name, &mut f_ty, &mut f_desc, errors) {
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

    if f_name.is_unset() {
        errors.spanned(&meta.path, "`field(...)` requires `name = \"...\"`");
    }
    if f_ty.is_unset() {
        errors.spanned(&meta.path, "`field(...)` requires `ty = \"...\"`");
    }
    if let (AttrSlot::Valid(f_name), AttrSlot::Valid(f_ty)) = (f_name, f_ty) {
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
                desc: f_desc.take_valid(),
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
    let schema_source = std::mem::take(&mut container.schema_source);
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
    let register_members = lazy(|out| {
        let cs = Span::call_site();
        for m in members.iter().filter(|m| !m.unchecked) {
            emit_type_fn(
                meta,
                "register_output",
                m.inner_ty,
                Some("__artemis_registry"),
                true,
                out,
            );
            emit::ident(out, "__artemis_registry", cs);
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "add_interface_impl", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit_graphql_type_name_call(m.inner_ty, meta, a);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit::str_lit(a, &type_name, cs);
            });
            emit::punct(out, ';', Spacing::Alone, cs);
        }
    });

    let register_field_types = lazy(|out| {
        for f in &iface_fields {
            emit_type_fn(
                meta,
                "register_output",
                &f.ty,
                Some("__artemis_registry"),
                true,
                out,
            );
            for a in &f.args {
                emit_type_fn(
                    meta,
                    "register_input",
                    &a.ty,
                    Some("__artemis_registry"),
                    true,
                    out,
                );
            }
        }
    });

    let field_meta_exprs = lazy(|out| {
        let cs = Span::call_site();
        for f in &iface_fields {
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "field", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                meta.emit(a, cs);
                emit::colon2(a, cs);
                emit::ident(a, "FieldMeta", cs);
                emit::colon2(a, cs);
                emit::ident(a, "new", cs);
                emit::group(a, Delimiter::Parenthesis, cs, |n| {
                    emit::str_lit(n, &f.name, cs);
                    emit::punct(n, ',', Spacing::Alone, cs);
                    emit_type_fn(meta, "output_type_ref", &f.ty, None, false, n);
                });
                emit_opt_desc(f.desc.as_deref(), a);
                for arg in &f.args {
                    emit::punct(a, '.', Spacing::Alone, cs);
                    emit::ident(a, "arg", cs);
                    emit::group(a, Delimiter::Parenthesis, cs, |aa| {
                        meta.emit(aa, cs);
                        emit::colon2(aa, cs);
                        emit::ident(aa, "InputValueMeta", cs);
                        emit::colon2(aa, cs);
                        emit::ident(aa, "new", cs);
                        emit::group(aa, Delimiter::Parenthesis, cs, |an| {
                            emit::str_lit(an, &arg.name, cs);
                            emit::punct(an, ',', Spacing::Alone, cs);
                            emit_type_fn(meta, "input_type_ref", &arg.ty, None, false, an);
                        });
                        emit_opt_desc(arg.desc.as_deref(), aa);
                        if let Some(def) = &arg.default {
                            def.emit_call(meta, krate, aa);
                        }
                        arg.directives.emit_calls(meta, aa);
                    });
                }
                f.directives.emit_calls(meta, a);
            });
        }
    });

    let container_desc_call = lazy(|out| emit_opt_desc(container_desc.as_deref(), out));
    let container_dir_calls = lazy(|out| container.directives.emit_calls(meta, out));
    let implements_calls = lazy(|out| emit_implements_calls(&implements, out));
    let register_body = quote! {
        #register_field_types
        __artemis_registry.register_interface(
            #meta::InterfaceMeta::new(#type_name)
                #container_desc_call
                #implements_calls
                #container_dir_calls
                #field_meta_exprs
        );
        #register_members
    };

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
